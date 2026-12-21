package ingress

// 定时触发（工作流 on: schedule）：托管平台不会为 cron 到点发事件——GitHub 是平台自己有定时器。
// 我们这边定时器放在接入层：它已经知道有哪些仓库、怎么取默认分支上的工作流文件；到点后合成一个
// schedule 事件，走与手动触发相同的路径（submit）交控制面建 run。
//
// 规则照 GitHub（workflow-syntax 的 on.schedule、events-that-trigger-workflows 的 schedule 两节）：
//   - 只跑默认分支的最新提交；
//   - cron 五个字段（分 时 日 月 周），缺省按 UTC；一个工作流可以写多条，哪条到点就按哪条触发一次；
//   - 同一个（仓库、工作流、cron）两次触发至少隔 5 分钟；
//   - 判的是「到没到这一分钟」：进程没在跑的那段时间错过的时刻不补发（GitHub 文档也写了延迟太大时
//     定时的那一次可能被跳过）。
//
// 幂等靠账本：每次触发先在 deliveries 里落一行，编号 = schedule-<仓库|工作流|cron 的摘要>-<UTC 分钟>，
// 主键撞上就是这一刻已经触发过——重复扫描、进程重启、多实例都不会重复建构建。
//
// 两个平台上可以有同名的仓库：定时器盯着的仓库、内存里的条目、投递编号都带着平台（见 scheduleTarget / scheduleIDFor）。

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	// 账本里定时触发的投递：source / event_header / event_name 三列记的都是它
	scheduleSource = "schedule"
	// 投递编号末尾的时刻格式：UTC 的年月日时分
	scheduleStamp = "200601021504"
	// 同一个（仓库、工作流、cron）两次触发至少隔多久（同 GitHub：定时最密 5 分钟一次）
	scheduleMinGap = 5 * time.Minute
	// 「这个仓库取不到工作流」这类原因：记过一次之后多久内不重复记
	scheduleNoteEvery = 10 * time.Minute
	// 本地目录模式读不出分支名时，默认分支叫什么
	scheduleDefaultBranch = "main"
)

// scheduleRepo：一个仓库默认分支上的定时条目——刷新一次之后不再改（刷新 = 整个换掉）。
type scheduleRepo struct {
	ref       string                 // 默认分支的完整引用（refs/heads/…）
	sha       string                 // 默认分支当前的提交号
	workflows map[string][]*cronSpec // 工作流路径 → 它声明的 cron（按文件里的先后）
}

// scheduleTarget：定时器盯着的一个仓库——哪个平台上的、叫什么。
type scheduleTarget struct {
	provider string
	repo     string
}

// scheduleState：定时器的记忆（只在进程里，重启后从账本接着算）。
type scheduleState struct {
	mu        sync.Mutex
	loaded    bool                             // 仓库清单读到过一次没有（没读到之前不对表：那一刻不记成「判过了」）
	refreshed time.Time                        // 上一次刷新清单的时刻
	repos     map[scheduleTarget]*scheduleRepo // 平台 + 仓库 → 默认分支上的定时条目
	last      time.Time                        // 上一次对到哪一分钟（零值 = 这个进程还没对过表）
	noted     map[string]time.Time             // 同一个原因上一次记日志的时刻
}

type scheduleDeclined struct {
	raw, why string // 写了但不生效的 cron：原文与原因
}

// ── 工作流里的声明 ─────────────────────────────────────────

// scheduleCrons：工作流文件里 on: schedule 声明的 cron（按文件里的先后）。declined 是写了但不生效的条目。
// `on:` 里没有 schedule = 两个都空；文件不是合法的 YAML 也算没有（建 run 时控制面会把这个文件判成
// 编译失败，定时器不替它报错）。
func scheduleCrons(content []byte) (crons []*cronSpec, declined []scheduleDeclined) {
	var doc yaml.Node
	if err := yaml.Unmarshal(content, &doc); err != nil {
		return nil, nil
	}
	// yaml.Unmarshal 进 yaml.Node 得到的是文档节点，映射在它的第一个孩子上
	root := &doc
	if root.Kind == yaml.DocumentNode && len(root.Content) == 1 {
		root = root.Content[0]
	}
	// YAML 1.1 把不带引号的 on 当成布尔值（GitHub 自己的解析器就是这样，所以工作流里 on 与 true 等价）；
	// yaml.v3 按 1.2 解析成字符串。两种键名都认。
	on := yamlMapGet(yamlMap(root), "on")
	if on == nil {
		on = yamlMapGet(yamlMap(root), "true")
	}
	if on == nil {
		return nil, nil
	}
	var entries []*yaml.Node
	switch on.Kind {
	case yaml.MappingNode:
		spec := yamlMapGet(on, "schedule")
		if spec == nil {
			return nil, nil
		}
		if spec.Kind == yaml.MappingNode {
			entries = []*yaml.Node{spec} // schedule: {cron: …}——只写一条时的简写
		} else if spec.Kind == yaml.SequenceNode {
			entries = spec.Content
		}
	default:
		// on: schedule（或者 on: [push, schedule]）：声明了却没写 cron，没有可定时的东西
		return nil, nil
	}
	for _, entry := range entries {
		item := yamlMap(entry)
		cronNode := yamlMapGet(item, "cron")
		if item == nil || cronNode == nil || cronNode.Kind != yaml.ScalarNode {
			continue // 写法不对（不是映射、没有 cron）：控制面建 run 时会报错
		}
		raw := strings.Join(strings.Fields(cronNode.Value), " ")
		// 时区：缺省 UTC；写了就按它判到点（IANA 时区名，同 GitHub）。时区名不可用 = 这一条不生效——
		// 不能悄悄按 UTC 跑，那会在错的时刻触发。
		loc := time.UTC
		if tz := yamlMapGet(item, "timezone"); tz != nil {
			loaded, err := scheduleTimeZone(tz)
			if err != nil {
				declined = append(declined, scheduleDeclined{raw, "timezone 不是可用的时区名"})
				continue
			}
			loc = loaded
		}
		c, err := parseCron(raw, loc)
		if err != nil {
			declined = append(declined, scheduleDeclined{raw, "cron 写法不对"})
			continue
		}
		crons = append(crons, c)
	}
	return crons, declined
}

// scheduleTimeZone 读工作流里 timezone 的值（必须是一个标量），换成时区。
func scheduleTimeZone(n *yaml.Node) (*time.Location, error) {
	if n.Kind != yaml.ScalarNode {
		return nil, fmt.Errorf("timezone 要写成时区名")
	}
	return time.LoadLocation(strings.TrimSpace(n.Value))
}

// yamlMap：这个节点是映射就是它本身，否则 nil。
func yamlMap(n *yaml.Node) *yaml.Node {
	if n != nil && n.Kind == yaml.MappingNode {
		return n
	}
	return nil
}

// yamlMapGet：映射里键名等于 key 的那一项的值（键按标量的原文比，不看它的类型）。
func yamlMapGet(m *yaml.Node, key string) *yaml.Node {
	if m == nil {
		return nil
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Kind == yaml.ScalarNode && m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

// scheduleID：缺省平台上的仓库，定时触发的投递编号的固定前缀——schedule-<仓库|工作流|cron 的摘要>。同一条 cron 各次触发的
// 编号只差末尾的时刻，所以按编号就能查到最近一次是何时触发的。
func scheduleID(repo, path, cron string) string {
	sum := sha256.Sum256([]byte(repo + "\x00" + path + "\x00" + cron))
	return "schedule-" + hex.EncodeToString(sum[:8])
}

// scheduleIDFor：任何一个平台上的仓库的同一样东西。缺省平台的编号算法保持不变（账本里已有的定时投递编号对得上，
// 「最近一次触发」的间隔限制照常生效）；别的平台在摘要里加上平台——两个平台上的同名仓库各有各的编号。
func (e *Engine) scheduleIDFor(provider, repo, path, cron string) string {
	provider = e.store.platform(provider)
	if provider == e.store.fallback {
		return scheduleID(repo, path, cron)
	}
	sum := sha256.Sum256([]byte(provider + "\x00" + repo + "\x00" + path + "\x00" + cron))
	return "schedule-" + hex.EncodeToString(sum[:8])
}

// scheduleTitle：定时触发事件的标题（与手动触发的标题同一个写法）。
func scheduleTitle(workflow string) string {
	return "定时触发 " + workflow
}

// ── 仓库清单与定时条目 ───────────────────────────────────────

// scheduleRepoList：定时器要盯着哪些仓库，不需要另外配置。
// 本地目录模式：根目录下两层目录（所有者/仓库），名字转小写——控制面登记的仓库名统一是小写。
// atomgit 模式：账本里出现过的仓库（接入层手里只有收过事件、被手动触发过的仓库；仓库密钥在控制面，这里不存）。
// 两处都带着平台：账本里记着仓库最近一次投递的平台。
func (e *Engine) scheduleRepoList(ctx context.Context) ([]scheduleTarget, error) {
	if e.listScheduleRepos != nil {
		names, err := e.listScheduleRepos(ctx)
		if err != nil {
			return nil, err
		}
		return e.scheduleTargets(names)
	}
	if e.cfg.ForgeMode == "local" {
		names, err := localScheduleRepos(e.cfg.LocalRoot)
		if err != nil {
			return nil, err
		}
		return e.scheduleTargets(names)
	}
	refs, err := e.store.ListRepos()
	if err != nil {
		return nil, err
	}
	out := make([]scheduleTarget, 0, len(refs))
	for _, r := range refs {
		out = append(out, scheduleTarget{provider: r.Provider, repo: r.Repo})
	}
	return out, nil
}

// scheduleTargets：不带平台的仓库名 → 平台 + 仓库。平台按这个仓库在账本里最近一次投递的平台算（新仓库用缺省平台）。
func (e *Engine) scheduleTargets(repos []string) ([]scheduleTarget, error) {
	out := make([]scheduleTarget, 0, len(repos))
	for _, repo := range repos {
		provider, err := e.providerFor("", repo)
		if err != nil {
			return nil, err
		}
		out = append(out, scheduleTarget{provider: provider, repo: repo})
	}
	return out, nil
}

func localScheduleRepos(root string) ([]string, error) {
	owners, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil // 根目录还没有任何仓库
		}
		return nil, &OSError{err}
	}
	var repos []string
	for _, owner := range owners {
		if !owner.IsDir() || !plainDirName(owner.Name()) {
			continue
		}
		names, err := os.ReadDir(filepath.Join(root, owner.Name()))
		if err != nil {
			continue // 这个所有者目录读不了：跳过它（下一次刷新再看）
		}
		for _, name := range names {
			if name.IsDir() && plainDirName(name.Name()) {
				repos = append(repos, strings.ToLower(owner.Name())+"/"+strings.ToLower(name.Name()))
			}
		}
	}
	sort.Strings(repos)
	return repos, nil
}

// refreshSchedules：隔一段时间（可配，缺省 5 分钟）重新读一遍各仓库默认分支上的工作流文件。
// 平时每个仓库只在刷新时读一次文件，对表的那一轮只看内存里的条目。读不到的仓库这一轮不盯着它；
// 清单整体读不到时沿用上一次的。
func (e *Engine) refreshSchedules(ctx context.Context, now time.Time) {
	every := time.Duration(e.cfg.SchedulerRefreshSeconds * float64(time.Second))
	e.sched.mu.Lock()
	if e.sched.loaded && now.Sub(e.sched.refreshed) < every {
		e.sched.mu.Unlock()
		return
	}
	e.sched.mu.Unlock()

	targets, err := e.scheduleRepoList(ctx)
	if err != nil {
		e.schedNote("list", "定时触发：列不出仓库，这一轮跳过", "error", logError(err))
		return
	}
	fresh := map[scheduleTarget]*scheduleRepo{}
	for _, t := range targets {
		if ctx.Err() != nil {
			return
		}
		if sr := e.refreshScheduleRepo(ctx, t.provider, t.repo); sr != nil {
			fresh[t] = sr
		}
	}
	e.sched.mu.Lock()
	e.sched.repos, e.sched.refreshed, e.sched.loaded = fresh, now, true
	e.sched.mu.Unlock()
}

// refreshScheduleRepo：读一个仓库默认分支上的工作流，挑出声明了 schedule 的。
// 仓库不存在 → nil；取不到（平台出错、文件读不了）→ nil，这一轮跳过它。
func (e *Engine) refreshScheduleRepo(ctx context.Context, provider, repo string) *scheduleRepo {
	sr := &scheduleRepo{workflows: map[string][]*cronSpec{}}
	forge := e.forgeFor(provider)
	// 同一个原因 10 分钟内只记一次日志（见 schedNote）：原因的键带着平台——两个平台上的同名仓库各记各的
	key := func(what string) string { return what + ":" + provider + ":" + repo }
	info, err := forge.RepoLookup(ctx, repo)
	if err != nil {
		e.schedNote(key("lookup"), "定时触发：查不到仓库的信息，这一轮跳过", "platform", provider, "repo", repo, "error", logError(err))
		return nil
	}
	if info == nil {
		return nil // 仓库不存在了（目录删了、平台上没有）
	}
	branch := info.DefaultBranch
	if branch == "" {
		branch = localDefaultBranch(e.cfg.LocalRoot, repo)
	}
	sr.ref = "refs/heads/" + branch
	sr.sha = info.DefaultSHA
	if sr.sha == "" {
		// 本地目录模式：按分支名算出的固定值（与手动触发同一个 ref 得到的一样）；atomgit 模式：解析默认分支
		sha, err := forge.ResolveSHA(ctx, repo, branch)
		if err != nil {
			e.schedNote(key("sha"), "定时触发：取不到默认分支的提交号，这一轮跳过", "platform", provider, "repo", repo, "error", logError(err))
			return nil
		}
		if sha == nil {
			e.schedNote(key("sha"), "定时触发：解析不了默认分支，这一轮跳过", "platform", provider, "repo", repo, "branch", branch)
			return nil
		}
		sr.sha = *sha
	}
	paths, err := forge.ListWorkflows(ctx, repo, sr.sha, e.cfg.WorkflowDir)
	if err != nil {
		e.schedNote(key("list"), "定时触发：列不出工作流文件，这一轮跳过", "platform", provider, "repo", repo, "error", logError(err))
		return nil
	}
	for _, path := range paths {
		content, err := forge.ReadFile(ctx, repo, path, sr.sha)
		if err != nil {
			e.schedNote(key("read")+":"+path, "定时触发：读不到工作流文件", "platform", provider, "repo", repo, "workflow", path, "error", logError(err))
			continue
		}
		if content == nil {
			continue
		}
		crons, declined := scheduleCrons([]byte(*content))
		for _, d := range declined {
			e.schedNote(key("cron")+":"+path+":"+d.raw, "定时触发：这条 cron 不生效",
				"platform", provider, "repo", repo, "workflow", path, "cron", d.raw, "why", d.why)
		}
		if len(crons) > 0 {
			sr.workflows[path] = crons
		}
	}
	return sr
}

// localDefaultBranch：本地目录模式没有「默认分支」——目录里检出的那一份就是。目录是 git 检出时读
// .git/HEAD 里记的分支名；读不到（测试环境里是只放了工作流文件的普通目录）按 main。
func localDefaultBranch(root, repo string) string {
	raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(repo), ".git", "HEAD"))
	if err != nil {
		return scheduleDefaultBranch
	}
	head := strings.TrimSpace(string(raw))
	if strings.HasPrefix(head, "ref: refs/heads/") {
		return strings.TrimPrefix(head, "ref: refs/heads/")
	}
	return scheduleDefaultBranch
}

// schedNote：同一个原因 10 分钟内只记一次日志——取不到工作流的仓库每轮刷新都会再试一次，不这样就刷屏。
func (e *Engine) schedNote(key, msg string, kv ...any) {
	now := wallClock()
	e.sched.mu.Lock()
	if last, seen := e.sched.noted[key]; seen && now.Sub(last) < scheduleNoteEvery {
		e.sched.mu.Unlock()
		return
	}
	if e.sched.noted == nil {
		e.sched.noted = map[string]time.Time{}
	}
	e.sched.noted[key] = now
	e.sched.mu.Unlock()
	e.log.Warn(msg, kv...)
}

// ── 对表 ───────────────────────────────────────────────────

// ScheduleDue：定时器的一轮——对表。返回这一轮建出的定时触发投递条数。
// 判的是「上一次判过之后到现在」之间的每一分钟，不是只看现在这一分钟：扫描有抖动时两次扫描可能
// 分别落在 12:02:59 与 12:04:01，只看当下会漏掉 12:03。
// 进程刚起来（或上一次对表是很久以前）只往前多看「扫描间隔 + 1 分钟」：再往前的时刻是进程没在跑时错过的，不补发。
func (e *Engine) ScheduleDue(ctx context.Context) int {
	if !e.cfg.SchedulerEnabled {
		return 0
	}
	now := wallClock().UTC().Truncate(time.Minute)
	e.refreshSchedules(ctx, now)

	e.sched.mu.Lock()
	if !e.sched.loaded {
		e.sched.mu.Unlock()
		return 0
	}
	start := now.Add(-time.Duration((e.cfg.SchedulerScanSeconds + 60) * float64(time.Second)))
	if !e.sched.last.IsZero() && e.sched.last.Add(time.Minute).After(start) {
		start = e.sched.last.Add(time.Minute)
	}
	e.sched.last = now
	snapshot := make(map[scheduleTarget]*scheduleRepo, len(e.sched.repos))
	for t, sr := range e.sched.repos {
		snapshot[t] = sr
	}
	e.sched.mu.Unlock()

	targets := make([]scheduleTarget, 0, len(snapshot))
	for t := range snapshot {
		targets = append(targets, t)
	}
	// 先按平台、再按仓库：同一个仓库里的工作流按路径排（下面），整张表的顺序是固定的
	sort.Slice(targets, func(i, j int) bool {
		if targets[i].provider != targets[j].provider {
			return targets[i].provider < targets[j].provider
		}
		return targets[i].repo < targets[j].repo
	})
	fired := 0
	for at := start; !at.After(now); at = at.Add(time.Minute) {
		if ctx.Err() != nil {
			return fired
		}
		for _, t := range targets {
			sr := snapshot[t]
			paths := make([]string, 0, len(sr.workflows))
			for path := range sr.workflows {
				paths = append(paths, path)
			}
			sort.Strings(paths)
			for _, path := range paths {
				for _, c := range sr.workflows[path] {
					if c.match(at) && e.fireSchedule(ctx, t, sr, path, c, at) {
						fired++
					}
				}
			}
		}
	}
	return fired
}

// fireSchedule：某个（平台、仓库、工作流、cron）在 at 这一刻到点 → 落一条投递、交控制面建 run。
// 返回这一条投递是不是这次新建的。上一次触发还不到 5 分钟的那一次跳过；这一刻已经落过投递的也跳过
// （账本主键）。建 run 没建成时这一行留在 received：后台循环按退避再交，控制面按 delivery_id + 路径查重。
func (e *Engine) fireSchedule(ctx context.Context, t scheduleTarget, sr *scheduleRepo, path string, c *cronSpec, at time.Time) bool {
	prefix := e.scheduleIDFor(t.provider, t.repo, path, c.raw)
	last, ok, err := e.store.LastScheduleFire(prefix)
	if err != nil {
		e.schedNote("ledger:"+t.provider+":"+t.repo, "定时触发：查不到上一次触发的时刻", "platform", t.provider, "repo", t.repo, "error", logError(err))
		return false
	}
	if ok {
		if lastAt, perr := time.Parse(scheduleStamp, strings.TrimPrefix(last, prefix+"-")); perr == nil &&
			at.Sub(lastAt) < scheduleMinGap {
			return false // 比 GitHub 允许的最短间隔还密：限流
		}
	}
	did := prefix + "-" + at.Format(scheduleStamp)
	// 账本里存的 JSON 键序固定：ref、workflow、schedule（后台重试与「重新运行」都从这里读回去）
	payloadText, perr := pyDumpsSeps(newOD("ref", sr.ref, "workflow", path, "schedule", c.raw), spacedJSON)
	if perr != nil {
		panic(perr)
	}
	if uerr := encodeUTF8(payloadText); uerr != nil {
		panic(uerr)
	}
	inserted, err := e.store.InsertDelivery(DeliveryInsert{
		DeliveryID: did, Source: scheduleSource, EventHeader: scheduleSource, Repo: t.repo,
		EventName: EventSchedule, HeadSHA: strp(sr.sha), Payload: payloadText, Provider: t.provider,
	})
	if err != nil {
		e.schedNote("ledger:"+t.provider+":"+t.repo, "定时触发：落账本失败", "platform", t.provider, "repo", t.repo, "workflow", path, "error", logError(err))
		return false
	}
	if !inserted {
		return false
	}
	ev := ScheduleEvent(did, t.repo, sr.ref, sr.sha, c.raw, scheduleTitle(path))
	results, _, err := e.submit(ctx, &Delivery{DeliveryID: did, Provider: t.provider}, ev, []string{path}, false)
	if err != nil {
		e.log.Warn("定时触发：这次没建成，交给后台重试", "delivery", did, "workflow", path, "error", logError(err))
		return false
	}
	if err := e.store.SetDelivery(did, map[string]any{"state": "submitted", "reason": summary(results)}); err != nil {
		e.schedNote("ledger:"+t.provider+":"+t.repo, "定时触发：记结果失败", "platform", t.provider, "repo", t.repo, "workflow", path, "error", logError(err))
		return false
	}
	created := 0
	for _, item := range results {
		if truthy(item.RunID) {
			created++
		}
	}
	e.log.Info("定时触发", "platform", t.provider, "repo", t.repo, "workflow", path, "cron", c.raw, "delivery", did, "created", created)
	return true
}

// scheduleAgain：后台循环处理一条定时触发的投递——对表时控制面没接住（在重启），或者有人对它调了 replay。
// 这一行记着当初的 ref / 工作流 / cron（载荷）和提交号（head_sha 列），原样再交一遍。
func (e *Engine) scheduleAgain(ctx context.Context, d *Delivery) error {
	did := d.DeliveryID
	savedAny, err := decodeJSONText(d.Payload)
	if err != nil {
		e.setState(did, "failed", trunc("bad_payload: "+err.Error(), maxReason))
		return nil
	}
	saved, isDict := savedAny.(map[string]any)
	if !isDict {
		panic(&internalError{Kind: "AttributeError", Msg: "'" + pyTypeName(savedAny) + "' object has no attribute 'get'"})
	}
	ref, _ := saved["ref"].(string)
	workflow, _ := saved["workflow"].(string)
	cron, _ := saved["schedule"].(string)
	if ref == "" || workflow == "" || cron == "" {
		e.setState(did, "failed", "bad_payload: 载荷里缺 ref / workflow / schedule")
		return nil
	}
	ev := ScheduleEvent(did, d.Repo, ref, textOf(d.HeadSHA), cron, scheduleTitle(workflow))
	results, _, err := e.submit(ctx, d, ev, []string{workflow}, false)
	if err != nil {
		if retryable(err) {
			e.retryOrFail(d, err)
			return nil
		}
		return err
	}
	must(e.store.SetDelivery(did, map[string]any{"state": "submitted", "reason": summary(results)}))
	return nil
}
