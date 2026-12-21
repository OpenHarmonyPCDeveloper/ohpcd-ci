package ingress

// 手动触发入口在引擎这一侧的两件事，对应两条管理接口：
//
//   - WorkflowFiles：取一个仓库某个 ref 上的全部工作流文件（含全文）——「运行工作流」的界面用它列出可选项；
//   - Rerun：拿一条投递当初的事件，换一个新的投递编号再交一遍控制面，建出新的 run——「重新运行」。
//
// 「重新运行」为什么必须换投递编号：控制面按（租户, delivery_id, workflow 路径）查重，同一个 delivery_id
// 再交一次只会拿回已有的 run（created=false, reason=duplicate）——现有的 Replay 对已经建过 run 的投递就是这个
// 结果。所以重新运行是一条新的投递；新编号被重复提交时（后台循环接着处理它、有人对它调 replay），控制面会查重，
// 这正是要的。
//
// 「重新运行」不改写事件：事件的 actor 还是当初触发那次构建的人（GitHub 的规矩：重新运行时 actor 不变，权限也沿用
// 它的），发起重新运行的人与「重新运行自哪个 run」作为事件体上两个可选的字段（triggering_actor / rerun_of）交给控制面。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// ── 取工作流文件 ─────────────────────────────────────────────

type workflowFile struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

// WorkflowListing：GET /v1/repos/workflows 的应答。Items 一定是数组（没有工作流文件时是 []）。
type WorkflowListing struct {
	Repo    string         `json:"repo"`
	Ref     string         `json:"ref"` // 没给 ref 而平台答得出默认分支时，是默认分支的名字
	HeadSHA *string        `json:"head_sha"`
	Items   []workflowFile `json:"items"`
}

// notFoundError：要的仓库 / ref 不存在（接口回 404，detail 就是 Why）。
type notFoundError struct{ Why string }

func (e *notFoundError) Error() string { return e.Why }

// WorkflowFiles：repo 的 ref 上 workflow 目录下的全部文件（.yml / .yaml，路径排序，带全文）。
//   - ref 空 = 托管平台的默认分支；分支 / 标签 / 提交号都行，文件落在它对应的那个提交上（HeadSHA）。
//   - 本地目录模式忽略 ref（目录里只有一份检出），HeadSHA 为空。
//   - 仓库不存在、ref 不存在 → notFoundError；其余取不到的（平台连不上 / 拒绝、文件超过上限……）原样往上抛。
//     仓库存在、ref 也存在，只是没有 workflow 目录 → Items 为空，不是错。
//
// 单个文件的大小上限与建 run 时取 workflow 的上限是同一个（Forge.ReadFile 里的 maxFileBytes）。
func (e *Engine) WorkflowFiles(ctx context.Context, repo, ref string) (*WorkflowListing, error) {
	return e.WorkflowFilesFor(ctx, "", repo, ref)
}

// WorkflowFilesFor：同 WorkflowFiles，按 provider 这个平台取（空 = 按缺省平台，见 providerFor）。
func (e *Engine) WorkflowFilesFor(ctx context.Context, provider, repo, ref string) (*WorkflowListing, error) {
	if !strings.Contains(repo, "/") {
		return nil, &ValueError{Msg: "repo 要写成 owner/name"}
	}
	provider, err := e.providerFor(provider, repo)
	if err != nil {
		return nil, err
	}
	forge := e.forgeFor(provider)
	out := &WorkflowListing{Repo: repo, Ref: ref, Items: []workflowFile{}}
	// 列目录、读文件时交给平台的 ref：解析出来的提交号（两步落在同一个提交上）。本地目录模式用不上它。
	at := ref
	repoMissing := func() error {
		info, err := forge.RepoLookup(ctx, repo)
		if err != nil {
			return err
		}
		if info == nil {
			return &notFoundError{"repo not found"}
		}
		return nil
	}
	if e.cfg.ForgeMode == "local" {
		if err := repoMissing(); err != nil {
			return nil, err
		}
	} else {
		switch {
		case ref == "":
			// 默认分支：名字与提交号从平台上取（AtomGit 查分支表、GitHub 查仓库详情，都由适配器的 RepoLookup 做）。
			// 取不到（空仓库……）就让平台按它自己的默认分支列，提交号给不出
			info, err := forge.RepoLookup(ctx, repo)
			if err != nil {
				return nil, err
			}
			if info == nil {
				return nil, &notFoundError{"repo not found"}
			}
			if info.DefaultBranch != "" && info.DefaultSHA != "" {
				out.Ref, out.HeadSHA, at = info.DefaultBranch, strp(info.DefaultSHA), info.DefaultSHA
			}
		case LooksLikeSHA(ref):
			out.HeadSHA = strp(ref) // 提交号不用解析；存不存在等列目录的结果再说
		default:
			sha, err := forge.ResolveSHA(ctx, repo, ref)
			if err != nil {
				return nil, err
			}
			if sha == nil {
				if err := repoMissing(); err != nil { // 解析不了：分清是仓库没有还是这个 ref 没有
					return nil, err
				}
				return nil, &notFoundError{"ref not found"}
			}
			out.HeadSHA, at = sha, *sha
		}
	}
	paths, err := forge.ListWorkflows(ctx, repo, at, e.cfg.WorkflowDir)
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 && LooksLikeSHA(ref) {
		// 直接给提交号时没有「解析」这一步，列不到东西可能只是这个提交不存在
		if err := repoMissing(); err != nil {
			return nil, err
		}
		exists, err := forge.CommitExists(ctx, repo, ref)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, &notFoundError{"ref not found"}
		}
	}
	for _, path := range paths {
		content, err := forge.ReadFile(ctx, repo, path, at)
		if err != nil {
			return nil, err
		}
		if content == nil { // 列得到、读不到（列完到读之间被删了）：按取不到报
			return nil, &ForgeError{0, "取文件 " + path + ": 平台说没有这个文件"}
		}
		out.Items = append(out.Items, workflowFile{Path: path, Content: *content})
	}
	return out, nil
}

// ── 重新运行 ─────────────────────────────────────────────────

// textOf：账本里可为空的文本列（NULL / 没有这个值 → 空串）。
func textOf(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// rerunOptions：发起「重新运行」时请求体里的可选项。账本的 rerun_opts 列记着它（一段 JSON）——同步接口没走完时，
// 后台循环要照着它把同一个事件原样再交一遍。
type rerunOptions struct {
	Actor    string `json:"actor,omitempty"`    // 发起人：请求体给了才带（进事件体的 triggering_actor）
	Workflow string `json:"workflow,omitempty"` // 只重新运行这一个 workflow：记的是仓库里的完整路径
	RerunOf  string `json:"rerun_of,omitempty"` // 被重新运行的那个 run 的编号：原样带进事件体，不校验
}

// text：账本里的写法；三项都没给时是空串（记 NULL）。
func (o rerunOptions) text() string {
	if o == (rerunOptions{}) {
		return ""
	}
	raw, err := json.Marshal(o)
	if err != nil {
		panic(asInternal(err))
	}
	return string(raw)
}

// rerunOptionsOf：账本里记的可选项；空串 = 没记。
func rerunOptionsOf(text string) (rerunOptions, error) {
	var o rerunOptions
	if text != "" {
		if err := json.Unmarshal([]byte(text), &o); err != nil {
			return o, asInternal(err)
		}
	}
	return o, nil
}

// rerunRefused：这条投递现在不能重新运行。Status 是接口回的状态码（404 / 409），Code 是稳定的错误码，
// 接口把它写进 detail（有补充说明时 detail 是「<Code>: <Why>」）。
type rerunRefused struct {
	Status int
	Code   string
	Why    string
}

// 重新运行的错误码（detail 里冒号之前的那一段）。
const (
	codeNotFound         = "delivery not found"               // 404：没有这条投递
	codeNotSubmitted     = "delivery not submitted"           // 409：原投递不是已提交状态，Why 形如 state=ignored
	codeCannotBeRerun    = "delivery cannot be rerun"         // 409：已提交，但它当初的事件还原不出来（Why 说明原因）
	codeNoRunForWorkflow = "delivery has no run for workflow" // 409：指名要重新运行的 workflow，这条投递当初没建过 run
)

func (e *rerunRefused) Error() string {
	if e.Why == "" {
		return e.Code
	}
	return e.Code + ": " + e.Why
}

func cannotRerun(why string) error {
	return &rerunRefused{Status: http.StatusConflict, Code: codeCannotBeRerun, Why: why}
}

// isRerunRefusal：这条投递不能重新运行（rerunRefused）。
func isRerunRefusal(err error) bool {
	var refused *rerunRefused
	return errors.As(err, &refused)
}

// rerunPlan：一条投递当初的事件，还原成可以再交一遍的样子。
type rerunPlan struct {
	ev    *Event
	paths []string // 要交的 workflow 文件
	sha   string   // 当初的提交号——workflow 文件按它取，新 run 也建在它上
}

// rerunPlan：把 src 这条投递当初的事件还原出来，事件体里的 delivery_id 写成 deliveryID，再带上这次重新运行的
// 可选项（opts.Workflow 此时已经是仓库里的完整路径）。workflow 文件按当初的提交号取：取不到就报错，不换成最新的代码。
func (e *Engine) rerunPlan(ctx context.Context, src *Delivery, deliveryID string, opts rerunOptions) (*rerunPlan, error) {
	switch {
	case src.Source == "dispatch":
		return e.rerunDispatch(ctx, src, deliveryID, opts)
	case src.Source == scheduleSource:
		return e.rerunSchedule(ctx, src, deliveryID, opts)
	case src.EventName == EventRebuild:
		return e.rerunRebuild(ctx, src, deliveryID, opts)
	}
	return e.rerunWebhook(ctx, src, deliveryID, opts, true)
}

// applyRerunOptions：把这次重新运行的两个可选项写进事件体——控制面照它们记 run 的「发起人」（triggering_actor）
// 与「重新运行自哪个 run」（rerun_of）。没给就不带这个键。事件自己的 actor 不动。
func applyRerunOptions(ev *Event, opts rerunOptions) {
	if opts.Actor != "" {
		ev.Body["triggering_actor"] = opts.Actor
	}
	if opts.RerunOf != "" {
		ev.Body["rerun_of"] = opts.RerunOf
	}
}

// rerunWebhook：webhook 投递（push / 合并请求）：事件 = 当初的载荷 + 事件头重新归一化一遍。
// pinAction：合并请求的 action 以账本里记的为准。update 事件当初是 synchronize 还是 edited，取决于当时这个 PR
// 见过的头 SHA，那个「上一次的头」现在查不回来了；不钉住的话一律算 synchronize，可能建出当初并没有建的 run。
func (e *Engine) rerunWebhook(ctx context.Context, src *Delivery, deliveryID string, opts rerunOptions, pinAction bool) (*rerunPlan, error) {
	payloadAny, err := decodeJSONText(src.Payload)
	if err != nil {
		return nil, cannotRerun("bad_payload: " + err.Error())
	}
	ev, ignored, nerr := e.normalizeFor(src.Provider, src.EventHeader, deliveryID, payloadAny, nil)
	if nerr != nil {
		return nil, cannotRerun("bad_payload: " + nerr.Error())
	}
	if ignored != nil {
		return nil, cannotRerun(ignored.Reason)
	}
	if src.Source == reconcileSource {
		markReconciled(ev, src.Provider) // 「重新运行」一条对账补建的投递：来源标记照旧带上
	}
	if pinAction && src.Action != nil && ev.Name == EventPullRequest {
		ev.Action = src.Action
		ev.Body["action"] = *src.Action
		if raw, ok := ev.Body["raw"].(map[string]any); ok {
			raw["action"] = *src.Action
		}
	}
	sha := orString(textOf(src.HeadSHA), ev.HeadSHA())
	if sha == "" {
		return nil, cannotRerun("missing_head_sha")
	}
	applyRerunOptions(ev, opts)
	paths, err := e.workflowsAt(ctx, src.Provider, ev.Repo, sha, opts.Workflow)
	if err != nil {
		return nil, err
	}
	return &rerunPlan{ev: ev, paths: paths, sha: sha}, nil
}

// rerunDispatch：手动触发的投递。当初的 ref / 工作流 / 输入参数在载荷里（Dispatch 写进去的那个 JSON），
// 解析出来的提交号在 head_sha 列、触发人在 actor 列——按同样的规矩再合成一次 workflow_dispatch 事件。
func (e *Engine) rerunDispatch(ctx context.Context, src *Delivery, deliveryID string, opts rerunOptions) (*rerunPlan, error) {
	savedAny, err := decodeJSONTextOrdered(src.Payload) // 有序解析：输入参数的键序要同当初一样
	if err != nil {
		return nil, cannotRerun("bad_payload: " + err.Error())
	}
	saved, isDict := savedAny.(*od)
	if !isDict {
		return nil, cannotRerun("bad_payload: 载荷不是对象")
	}
	ref, hasRef := saved.Get("ref")
	refStr, isStr := ref.(string)
	if !hasRef || !isStr || refStr == "" {
		return nil, cannotRerun("bad_payload: 载荷里没有 ref")
	}
	var workflow string
	if w := saved.Vals["workflow"]; w != nil {
		s, isStr := w.(string)
		if !isStr {
			return nil, cannotRerun("bad_payload: workflow 不是字符串")
		}
		workflow = s
	}
	var inputs *od
	if in := saved.Vals["inputs"]; in != nil {
		m, isDict := in.(*od)
		if !isDict {
			return nil, cannotRerun("bad_payload: inputs 不是对象")
		}
		inputs = m
	}
	sha := textOf(src.HeadSHA)
	if sha == "" {
		return nil, cannotRerun("missing_head_sha")
	}
	wanted := workflow // 当初指名的 workflow；这次又指名了其中一个，就只交那一个
	if opts.Workflow != "" {
		wanted = opts.Workflow
	}
	paths, err := e.workflowsAt(ctx, src.Provider, src.Repo, sha, wanted)
	if err != nil {
		return nil, err
	}
	// 这次改动之前落账本的手动触发没有记触发人：按接口的缺省值算
	actor := orString(src.Actor, "manual")
	ev := DispatchEvent(deliveryID, src.Repo, refStr, sha, actor, inputs, dispatchTitle(workflow))
	applyRerunOptions(ev, opts)
	return &rerunPlan{ev: ev, paths: paths, sha: sha}, nil
}

// rerunSchedule：定时触发的投递。当初的 ref / 工作流 / cron 在载荷里（schedule.go 写进去的那个 JSON），
// 提交号在 head_sha 列——按同样的规矩再合成一次 schedule 事件，只交当初那一个工作流。
func (e *Engine) rerunSchedule(ctx context.Context, src *Delivery, deliveryID string, opts rerunOptions) (*rerunPlan, error) {
	savedAny, err := decodeJSONText(src.Payload)
	if err != nil {
		return nil, cannotRerun("bad_payload: " + err.Error())
	}
	saved, isDict := savedAny.(map[string]any)
	if !isDict {
		return nil, cannotRerun("bad_payload: 载荷不是对象")
	}
	ref, _ := saved["ref"].(string)
	workflow, _ := saved["workflow"].(string)
	cron, _ := saved["schedule"].(string)
	if ref == "" || workflow == "" || cron == "" {
		return nil, cannotRerun("bad_payload: 载荷里缺 ref / workflow / schedule")
	}
	sha := textOf(src.HeadSHA)
	if sha == "" {
		return nil, cannotRerun("missing_head_sha")
	}
	wanted := workflow // 这次又指名了其中一个，就只交那一个
	if opts.Workflow != "" {
		wanted = opts.Workflow
	}
	paths, err := e.workflowsAt(ctx, src.Provider, src.Repo, sha, wanted)
	if err != nil {
		return nil, err
	}
	ev := ScheduleEvent(deliveryID, src.Repo, ref, sha, cron, scheduleTitle(workflow))
	applyRerunOptions(ev, opts)
	return &rerunPlan{ev: ev, paths: paths, sha: sha}, nil
}

// rerunRebuild：/rebuild 评论建的投递。它自己那一行不是 run 的事件——rebuild 是拿「该 PR 最近一次 pull_request
// 投递」的事件重投的。账本里这一行只有 PR 号，当时的头 SHA 记在它建的 run 上：按（仓库、PR 号、头 SHA）把那条
// pull_request 投递找回来，照 rebuild 的做法拿它的事件当蓝本（action 不钉住，同 rebuild）。
func (e *Engine) rerunRebuild(ctx context.Context, src *Delivery, deliveryID string, opts rerunOptions) (*rerunPlan, error) {
	if src.PRNumber == nil {
		return nil, cannotRerun("missing_iid")
	}
	sha := textOf(src.HeadSHA) // 重新运行的投递自己记了提交号；/rebuild 那一行要去它建的 run 上看
	if sha == "" {
		runs, err := e.store.RunsForDelivery(src.DeliveryID)
		if err != nil {
			return nil, asInternal(err)
		}
		if len(runs) == 0 || textOf(runs[0].HeadSHA) == "" {
			return nil, cannotRerun("no run to rerun")
		}
		sha = *runs[0].HeadSHA
	}
	prior, err := e.store.PRDeliveryAtHead(src.Provider, src.Repo, *src.PRNumber, sha)
	if err != nil {
		return nil, asInternal(err)
	}
	if prior == nil {
		return nil, cannotRerun("prior pull_request event not found")
	}
	plan, err := e.rerunWebhook(ctx, prior, deliveryID, opts, false)
	if err != nil {
		return nil, err
	}
	plan.sha = sha
	return plan, nil
}

// filesGone：当初那个提交上的 workflow 文件列不到了（被强制推送覆盖……）。对外按上游出错报（502，文案同 ForgeError），
// 但它不是等一等就能好的：后台循环里直接记失败，不重试。
type filesGone struct{ ForgeError }

// Unwrap：让按类别的判断（upstream / classOf）把它当 ForgeError。
func (e *filesGone) Unwrap() error { return &e.ForgeError }

// workflowsAt：当初提交（sha）上要交的 workflow 文件。wanted 空 = 该提交上的全部；否则在其中筛出那一个
// （同 Dispatch 的规矩）。一条已经提交过的投递当初至少列到过一个 workflow，现在一个都列不到，说明那个提交上的文件
// 已经取不到了——如实报错，不拿最新代码凑数。平台本身出错（连不上、拒绝）原样往上抛，那一种等一等可能就好。
// 平台取这条投递的（provider；空 = 缺省平台）。
func (e *Engine) workflowsAt(ctx context.Context, provider, repo, sha, wanted string) ([]string, error) {
	paths, err := e.forgeFor(provider).ListWorkflows(ctx, repo, sha, e.cfg.WorkflowDir)
	if err != nil {
		return nil, err
	}
	paths = dispatchPaths(paths, wanted, e.cfg.WorkflowDir)
	if len(paths) == 0 {
		which := ""
		if wanted != "" {
			which = "：" + wanted
		}
		return nil, &filesGone{ForgeError{0, fmt.Sprintf("提交 %s 上取不到 workflow 文件%s（%s）", sha, which, e.cfg.WorkflowDir)}}
	}
	return paths, nil
}

// rerunWorkflow：请求里指名的 workflow（只写文件名也行，同 dispatch）→ 这条投递当初为它建出过 run 的那一个的完整路径。
// 重新运行是对着某一次构建的（GitHub 也是这样）：这个 workflow 当初没建出 run（没触发、名字不对……），就不能重新运行它。
func (e *Engine) rerunWorkflow(src *Delivery, workflow string) (string, error) {
	runs, err := e.store.RunsForDelivery(src.DeliveryID)
	if err != nil {
		return "", asInternal(err)
	}
	wanted := workflowFullPath(workflow, e.cfg.WorkflowDir)
	for _, r := range runs {
		if r.WorkflowPath == wanted || r.WorkflowPath == workflow {
			return r.WorkflowPath, nil
		}
	}
	return "", &rerunRefused{Status: http.StatusConflict, Code: codeNoRunForWorkflow, Why: workflow}
}

// eventActorOf：一条「重新运行」的投递照原投递抄事件触发人时的写法——只有手动触发的投递把触发人记在账本里
// （它的「重新运行」也照样记，下次再重新运行时沿用），webhook 投递的触发人在载荷里，这里不记。
func eventActorOf(src *Delivery) string {
	if src.Source == "dispatch" {
		return src.Actor
	}
	return ""
}

// rerunCancelsOlder：这次重新运行建出新 run 后，要不要照常取消同一 PR 上别的 SHA 还没跑完的 run（见 supersede）。
// 只有重新运行的是该 PR 目前记着的头 SHA 时才取消——那时别的 SHA 上的 run 确实是旧的。
// 重新运行一条旧投递（旧 SHA）时，别的 SHA 上的 run 是新的，不能取消。
// provider：这个 PR 所在仓库的平台（同一条投递的）。
func (e *Engine) rerunCancelsOlder(provider string, ev *Event) bool {
	if ev.PRNumber == nil {
		return false
	}
	head, err := e.store.PRHead(provider, ev.Repo, *ev.PRNumber)
	must(err)
	return head != nil && *head == ev.HeadSHA()
}

// Rerun：用一条投递当初的事件重新触发——以新的投递编号再交一遍控制面，建出新的 run；原投递那一行不动。
// 只有已提交（state=submitted）的投递能重新运行：还没处理完的等它处理完，处理失败的用 Replay 重新排队，
// 被忽略的当初就没有建 run。
// opts 是请求体里的可选项（见 rerunOptions）：指名了 workflow 就只重新运行它，而且它必须是这条投递当初建出过 run 的那一个。
// 错误：rerunRefused（这条投递不能重新运行）；其余同 Dispatch——上游出错原样返回，账本里新投递记 failed。
func (e *Engine) Rerun(ctx context.Context, deliveryID string, opts rerunOptions) (*DispatchResult, error) {
	src, err := e.store.GetDelivery(deliveryID)
	if err != nil {
		return nil, asInternal(err)
	}
	if src == nil {
		return nil, &rerunRefused{Status: http.StatusNotFound, Code: codeNotFound}
	}
	if src.State != "submitted" {
		return nil, &rerunRefused{Status: http.StatusConflict, Code: codeNotSubmitted, Why: "state=" + src.State}
	}
	if opts.Workflow != "" {
		path, err := e.rerunWorkflow(src, opts.Workflow)
		if err != nil {
			return nil, err
		}
		opts.Workflow = path
	}
	// 事件先按原编号还原，落账本拿到新编号后只换 delivery_id 这一个键（还原失败时账本里什么都不留）
	plan, err := e.rerunPlan(ctx, src, deliveryID, opts)
	if err != nil {
		return nil, err
	}
	row, err := e.store.InsertRerun(src, orString(src.RerunRoot, src.DeliveryID), plan.sha, eventActorOf(src), opts.text())
	if err != nil {
		return nil, asInternal(err)
	}
	plan.ev.Body["delivery_id"] = row.DeliveryID
	results, _, err := e.submit(ctx, row, plan.ev, plan.paths, e.rerunCancelsOlder(row.Provider, plan.ev))
	if err != nil {
		e.failSync(row.DeliveryID, err, "重新运行")
		return nil, err
	}
	if err := e.store.SetDelivery(row.DeliveryID, map[string]any{"state": "submitted", "reason": summary(results)}); err != nil {
		return nil, asInternal(err)
	}
	logged := []any{"delivery", deliveryID, "rerun", row.DeliveryID}
	if opts.Workflow != "" {
		logged = append(logged, "workflow", opts.Workflow)
	}
	if opts.Actor != "" {
		logged = append(logged, "by", opts.Actor)
	}
	e.log.Info("投递重新运行", logged...)
	return newDispatchResult(row.DeliveryID, plan.sha, results), nil
}

// rerunAgain：后台循环处理一条「重新运行」的投递——同步接口没走完（进程在半路挂了），或者有人对它调了 replay。
// 这一行记着当初的事件（载荷、事件头、提交号）和这次重新运行的可选项，原样再交一遍：控制面按 delivery_id + 路径查重，
// 建过的 run 原样返回，没建成的这一次补上。
func (e *Engine) rerunAgain(ctx context.Context, d *Delivery) error {
	did := d.DeliveryID
	opts, err := rerunOptionsOf(d.RerunOpts)
	if err != nil {
		return err // 账本里的可选项坏了：没预料的错，交给上层记 internal_error
	}
	plan, err := e.rerunPlan(ctx, d, did, opts)
	if err != nil {
		var gone *filesGone
		if errors.As(err, &gone) || isRerunRefusal(err) {
			// 等一等也不会好的（当初提交上的文件没了、当初的事件还原不出来）：直接记失败，不重试
			why := err.Error()
			if gone != nil {
				why = classOf(err) + ": " + why // 与接口上的 502 同一个写法：类名 + 文案
			}
			e.setState(did, "failed", trunc("rerun: "+why, maxReason))
			return nil
		}
		if upstream(err) {
			e.retryOrFail(d, err) // 平台 / 控制面暂时取不到：同其它投递一样退避重试
			return nil
		}
		return err
	}
	results, _, err := e.submit(ctx, d, plan.ev, plan.paths, e.rerunCancelsOlder(d.Provider, plan.ev))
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
