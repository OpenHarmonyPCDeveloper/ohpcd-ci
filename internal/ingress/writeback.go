package ingress

// 回写：把 run 的状态写回托管平台的 PR 评论。
//
// AtomGit 没有 commit statuses / check-runs 接口，PR 评论是唯一的展示通道。评论尾部带 `<!-- LVL:n -->` +
// `<!-- CI-BOT:… -->` marker：同一 marker 的评论只保留一条、随状态更新（PATCH），不刷屏。
// 发到真的托管平台上的评论，marker 还带一段校验值，接入层只认「作者是自己的账号、校验值对得上」的评论
// （见下面「认出自己发的评论」一节）。
//
// 这个文件分两部分：
//
//   - 「每个构建一条评论」（MarkerFor / Render / Upsert 及它们用到的小函数）：
//     marker 按构建编号区分、等级「排队 0 < 运行中 1 < 已完成 2」且高的
//     不被低的覆盖。接入层平时**不**走这一套发评论，只在给旧版留下的评论收尾时用到 Render / MarkerFor；
//     这一部分的行为由 writeback_test.go 钉着，要改它们，连同那批测试的预期一起改。
//   - 「按提交合并」（文件后半）：一个合并请求事件会建出多个 run，它们的结果合并成**每个提交
//     一条**评论，见那一节的说明。与 Python 版的这一处差异写在本仓库 docs/writeback.md 的「与 Python 版的差别」里。

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const (
	LevelQueued  = 0
	LevelRunning = 1
	LevelFinal   = 2

	PhaseQueued  = "queued"
	PhaseRunning = "running"
	PhaseFinal   = "final"
)

var (
	levelRe = regexp.MustCompile(`<!-- LVL:(\d+) -->`)

	icon = map[string]string{
		"success": "✅", "failure": "❌", "cancelled": "🚫", "timed_out": "⏱",
		"skipped": "➖", "startup_failure": "💥",
	}
	label = map[string]string{
		"success": "成功", "failure": "失败", "cancelled": "已取消", "timed_out": "超时",
		"skipped": "已跳过", "startup_failure": "启动失败（workflow 写法不在支持范围内）",
	}
	headline = map[string]string{
		PhaseQueued:  "⏳ 排队中",
		PhaseRunning: "🏃 运行中",
	}
)

// ── 每个构建一条评论 ──────────────────────────────────────────
// 下面这几个是每个构建一条评论的那一套（MarkerFor / Render / Upsert）。接入层发评论走文件后半的「按提交合并」；
// 这里的 LevelOf / PhaseOf / WithMarkers / conclusionCell / seconds 是两边共用的零件。

// LevelOf：阶段 → 等级（0 / 1 / 2）。
func LevelOf(phase string) int {
	switch phase {
	case PhaseRunning:
		return LevelRunning
	case PhaseFinal:
		return LevelFinal
	}
	return LevelQueued
}

// MarkerFor：一轮触发一条评论的标记——键用仓库内的 run 编号
// （旧网关那套用 buildid，互不冲突）。接入层只在认出旧版留下的评论时按这个写法去匹配它。
func MarkerFor(prNumber int64, runNumber *int64) string {
	n := "x"
	if runNumber != nil {
		n = strconv.FormatInt(*runNumber, 10)
	}
	return fmt.Sprintf("<!-- CI-BOT:pr-%d-r%s -->", prNumber, n)
}

// PhaseOf：run 状态 → 回写阶段。queued / action_required 都算排队。
func PhaseOf(status string, conclusion any) string {
	switch status {
	case "completed":
		return PhaseFinal
	case "in_progress":
		return PhaseRunning
	}
	return PhaseQueued
}

// seconds：耗时列。任一端缺、解析不了 → "—"。
// 两端都转成文本后直接按 ISO 8601 解析（不 strip、不替换 Z）；一端有时区一端没有是 TypeError，这里不接，
// 一路冒到 process_due 记 internal_error。
func seconds(started, completed any) string {
	if !truthy(started) || !truthy(completed) {
		return "—"
	}
	a, okA := fromISO(pyStr(started))
	b, okB := fromISO(pyStr(completed))
	if !okA || !okB {
		return "—"
	}
	if a.Aware != b.Aware {
		panic(&internalError{Kind: "TypeError", Msg: "can't subtract offset-naive and offset-aware datetimes"})
	}
	ai, bi := a.Instant(), b.Instant()
	// 相减按秒与微秒分别算（time.Duration 只有 ±292 年，datetime 的范围是 ±9000 多年），再按
	// 浮点除法算总秒数、向零截断。
	totalUS := (bi.Unix()-ai.Unix())*1000000 + int64(bi.Nanosecond()/1000-ai.Nanosecond()/1000)
	secs := int(float64(totalUS) / 1e6)
	if secs < 60 {
		return strconv.Itoa(secs) + "s"
	}
	q, r := floorDivMod(secs, 60)
	return fmt.Sprintf("%dm%02ds", q, r)
}

// conclusionCell：结论 → 图标 + 中文标签；不认识的结论原样给，没有结论给「未知」。
func conclusionCell(conclusion any) string {
	s, isStr := conclusion.(string)
	if !isStr || s == "" {
		if truthy(conclusion) {
			return "❔ " + pyStr(conclusion) // 平台把结论换成了别的类型：图标给问号，内容原样
		}
		return "❔ 未知"
	}
	ic, ok := icon[s]
	if !ok {
		ic = "❔"
	}
	lb, ok := label[s]
	if !ok {
		lb = s
	}
	return ic + " " + lb
}

// Render：评论正文（不含 marker），一个构建一条。
// run 是控制面 GET /v1/runs/{id} 的形状。接入层只用它给旧版留下、没写到「已完成」的那类评论补最终状态。
func Render(run map[string]any, prNumber int64, workflow, phase, publicBaseURL string) string {
	runNumber := run["run_number"]
	head := fmt.Sprintf("**OHPCD CI** · run #%s · `%s`", pyStr(runNumber), workflow)
	var line string
	if phase == PhaseFinal {
		line = conclusionCell(run["conclusion"])
	} else {
		line = headline[phase]
	}
	if status, ok := run["status"].(string); ok && status == "action_required" {
		line += " — 等待放行（fork PR / 首次贡献者 / 无写权限的 PR 不自动运行）"
	}
	lines := []string{head, "", line, ""}
	jobs, _ := run["jobs"].([]any)
	if len(jobs) > 0 {
		lines = append(lines, "| 作业 | 结论 | 耗时 |", "|---|---|---|")
		for _, j := range jobs {
			job, ok := j.(map[string]any)
			if !ok {
				continue
			}
			var cell string
			if truthy(job["conclusion"]) {
				cell = conclusionCell(job["conclusion"])
			} else if status, ok := job["status"].(string); ok && status == "in_progress" {
				cell = "🏃 运行中"
			} else {
				cell = "⏳ 排队中"
			}
			took := seconds(job["started_at"], job["completed_at"])
			lines = append(lines, fmt.Sprintf("| %s | %s | %s |", pyStr(job["name"]), cell, took))
		}
		lines = append(lines, "")
	}
	tail := []string{trunc(pyStr(or(run["head_sha"], "")), 10), pyStr(or(run["display_title"], ""))}
	var kept []string
	for _, t := range tail {
		if t != "" {
			kept = append(kept, t)
		}
	}
	lines = append(lines, strings.Join(kept, " · "))
	if truthy(run["error"]) {
		lines = append(lines, "", "```\n"+trunc(pyStr(run["error"]), 600)+"\n```")
	}
	if publicBaseURL != "" {
		lines = append(lines, "", fmt.Sprintf("[查看详情](%s/%s)", strings.TrimRight(publicBaseURL, "/"), pyStr(run["run_id"])))
	}
	return strings.Join(lines, "\n")
}

// WithMarkers：正文 + 等级标记 + 本轮 marker。
func WithMarkers(body, marker string, level int) string {
	return strings.TrimRightFunc(body, isPySpace) + fmt.Sprintf("\n\n<!-- LVL:%d -->\n%s", level, marker)
}

// Upsert：→ posted / updated / skipped（已有评论的等级不低于本次）。
// 平台侧错误原样返回。接入层发评论走 upsertListed。
func Upsert(ctx context.Context, forge Forge, repo string, prNumber int64, marker, body string, level int) (string, error) {
	var existing map[string]any
	comments, err := forge.ListPRComments(ctx, repo, prNumber)
	if err != nil {
		return "", err
	}
	for _, c := range comments {
		if _, ok := evInt(c, "id"); !ok {
			continue // 没有 id 就改不了；宁可重发一条新的，也不要在 PATCH 时才炸
		}
		if strings.Contains(pyStr(or(c["body"], "")), marker) {
			existing = c
			break
		}
	}
	full := WithMarkers(body, marker, level)
	if existing == nil {
		if _, err := forge.PostPRComment(ctx, repo, prNumber, full); err != nil {
			return "", err
		}
		return "posted", nil
	}
	found := levelRe.FindStringSubmatch(pyStr(or(existing["body"], "")))
	existingLevel := -1
	if len(found) > 1 {
		if n, err := strconv.ParseInt(found[1], 10, 32); err == nil {
			existingLevel = int(n)
		} else {
			existingLevel = int(^uint(0) >> 1) // 位数溢出：按「很高」算，不覆盖
		}
	}
	if existingLevel >= level {
		return "skipped", nil
	}
	id, _ := evInt(existing, "id")
	if _, err := forge.UpdatePRComment(ctx, repo, prNumber, id, full); err != nil {
		return "", err
	}
	return "updated", nil
}

// ── 按提交合并 ────────────────────────────────────────────────

// 一个合并请求事件会建出多个 run（仓库 .github/workflows/ 下每个 workflow 一个）。它们的结果不各发各的评论，
// 合并成**每个提交一条**——总览一行加一份明细，形态参照 GitHub 在合并请求上给的检查结果汇总。
//
//   - 归属键是「仓库 + 合并请求编号 + 头提交号」。合并请求每有一个新提交就有一条新的评论；这个提交触发的全部
//     workflow 的构建都列在这一条里，之后其中任何一个构建的状态变化都改这一条（原地编辑），不再新增评论。
//     有了新提交以后，旧提交那条评论不再跟着变；旧提交上没跑完的构建被取消时，那一条要更新到最终状态。
//   - 总览行：全部通过 / N 个失败 / 检查进行中 / 等待确认 / 全部已取消 …（见 tally.overview）。
//   - 明细：每个 workflow 一行——名字（链到门户上这次构建的详情页）、状态、耗时。同一提交上同一 workflow 有多次
//     构建（重新运行、/rebuild）时只列编号最大的那一次：重新运行之后看的是新的那一次，旧的那一次不再并列显示。
//   - 等级按整组算：组里的构建全部结束才是「已完成」（LVL:2）；否则有运行中的算 1，都在排队算 0。
//     先结束的那一个不能把评论锁在「已完成」上——锁了的话，其余构建的状态就更新不进去。
//
// 与 Python 版的差别、换版本时旧评论怎么收尾、哪些做法有 GitHub 文档作出处而哪些是按类比处理的，
// 写在本仓库的 docs/writeback.md 里。

// CommitMarker：一个提交一条评论的标记——pr-<编号>-<头提交号>。与旧网关（-b<buildid> / -pending-<sha8>）、
// 旧版接入层（-r<构建编号>）的标记都不一样，谁也不会认错谁的评论。
func CommitMarker(prNumber int64, headSHA string) string {
	if headSHA == "" {
		headSHA = "unknown" // 账本里没记提交号的 run 分不出是哪个提交的：同一个合并请求的归到同一条里
	}
	return fmt.Sprintf("<!-- CI-BOT:pr-%d-%s -->", prNumber, headSHA)
}

// ── 认出自己发的评论────────────────────────────
//
// 合并请求上的评论谁都能发，只凭正文里的标记认自己的评论是不够的：别人在评论里抄一段标记，接入层就会把那条当成
// 自己的去改——轻则状态评论停在别人写的内容上（正文里再写一个高等级，接入层从此不再更新它），重则把接入层渲染出来的
// 内容写进别人的评论。所以发到真的托管平台上的评论，两条都满足才算「接入层自己发的」：
//
//   - 作者是接入层发评论用的那个账号（令牌对应的用户名，见 AtomGitForge.OwnLogin）；
//   - 正文里的标记带着校验值：HMAC-SHA256(密钥, 平台 + 仓库 + 合并请求编号 + 头提交) 的前 12 位十六进制，密钥只有
//     接入层知道（见 commentSigner）。算不出校验值，把标记抄到别的评论（别的合并请求、别的仓库）里也对不上。
//
// 两条缺一条都不动它。找不到自己以前发的那条，就照常另发一条新的；别人写的评论从不修改，也从不删除（适配器里也没有
// 删除评论的接口）。换版本以前接入层自己发的那类评论不带校验值，从此也不再去改它。
// 本地目录模式（LocalForge）没有平台账号，评论日志里也只有接入层自己写的评论，那里照旧只凭标记认。

// ownLoginer：平台适配器能说出「这套令牌在平台上是哪个账号」。
type ownLoginer interface {
	OwnLogin(ctx context.Context) (string, error)
}

// commentIdentity：这一次回写里怎么认「接入层自己发的评论」，以及这次写出去的评论带哪个标记。
type commentIdentity struct {
	marker string // 这次写出去的评论带的标记

	// find：这个提交组的那条评论——接入层自己以前发的、带这个提交组标记的那一条；没有 → nil（照常另发一条新的）。
	find func(comments []map[string]any) map[string]any
	// owns：一条已经按别的办法找到的评论（比如按旧版的标记找到的）到底是不是接入层自己发的——不是就不动它。
	owns func(comment map[string]any) bool
}

// markerIdentity：只凭标记认的那一套（本地目录模式）：带这个标记的评论就是自己的，日志里的评论也都是自己发的。
func markerIdentity(marker string) commentIdentity {
	return commentIdentity{
		marker: marker,
		find:   func(comments []map[string]any) map[string]any { return commentWith(comments, marker) },
		owns:   func(map[string]any) bool { return true },
	}
}

// commentAuthor：一条评论的作者是平台上的哪个用户。用户对象在 user 或 author 里，用户名叫 login 或 username
// （与 forge.go 读合并请求作者的写法一致）；这些字段都没有的算「不知道是谁写的」，不当成自己的。
func commentAuthor(comment map[string]any) string {
	author := obj(or(comment["user"], comment["author"]))
	return firstText(author["login"], author["username"])
}

// markerScope：校验值算进去的几项。标记只对「这个平台上的这个仓库的这个合并请求的这个提交」有效。
type markerScope struct {
	provider string
	repo     string // 小写（与提交组的归属键一致）
	prNumber int64
	headSHA  string
}

// markerCheckHex：校验值的位数（十六进制字符）。
const markerCheckHex = 12

// message：校验值算进去的内容。头提交号为空时与 CommitMarker 用同一个约定（unknown）。
func (s markerScope) message() string {
	head := s.headSHA
	if head == "" {
		head = "unknown"
	}
	return s.provider + "\n" + s.repo + "\n" + strconv.FormatInt(s.prNumber, 10) + "\n" + head
}

// commentSigner：给评论标记算校验值用的密钥表。表里可以同时有新旧几把（换密钥期间）：校验时哪一把算出来都算数，
// 新写的标记用第一把算。密钥从哪来见 newCommentSigner。
type commentSigner struct {
	keys [][]byte // 每把密钥各自派生出来的子密钥
}

// markerKeyLabel：从配置里的密钥派生子密钥时用的用途标签。这些密钥本来是拿来验 webhook 签名 / 调控制面的，
// 不直接当 HMAC 的密钥用，两边各自派生一把，一处泄出来牵连不到另一处。
// 改动这个标签等于把密钥全换了一遍：已有的评论从此认不出来，接入层会另发一条新的。
var markerKeyLabel = []byte("ohpcd-scheduler/ingress:comment-marker:v1")

// newCommentSigner：给评论标记算校验值的密钥。不另加配置，用接入层本来就长期持有的密钥：
//   - 实例级 webhook 密钥（配置里的 webhook_secret；逗号分隔可以写几把，换密钥期间新旧并存）。接入层靠它判断
//     「这条投递确实是发给本部署的」，除接入层之外只有配置 webhook 的那一端知道，能往合并请求上写评论的人拿不到。
//     不用每仓的 webhook 密钥——那一套只在收到投递之后缓存 30 秒、按密钥编号取，回写评论时（可能在几天以后）
//     无从知道这个仓库当时用的是哪一把；密钥一删，用它签过的旧评论也就认不出来了。
//   - 一把 webhook 密钥都没配（非 prod 环境）：用控制面令牌顶上。
//   - 两样都没有：现生成一把，只在本进程内有效。重启以后旧评论认不出来，接入层会另发一条新的，不会去改认不出的评论。
//
// 配置里一把密钥都没有时 keys 为空，调用方按错误处理（见 Engine.commentMarkerFor）。
func newCommentSigner(secrets []string, controlToken string) *commentSigner {
	sources := make([]string, 0, len(secrets)+1)
	sources = append(sources, secrets...)
	if len(sources) == 0 && controlToken != "" {
		sources = append(sources, controlToken)
	}
	s := &commentSigner{}
	for _, secret := range sources {
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write(markerKeyLabel)
		s.keys = append(s.keys, mac.Sum(nil))
	}
	if len(s.keys) == 0 {
		var b [32]byte
		if _, err := rand.Read(b[:]); err == nil {
			s.keys = append(s.keys, b[:])
		}
	}
	return s
}

// signedMarker：这个提交组的标记，用第 i 把密钥算校验值。
func (s *commentSigner) signedMarker(scope markerScope, i int) string {
	mac := hmac.New(sha256.New, s.keys[i])
	mac.Write([]byte(scope.message()))
	sum := mac.Sum(nil)[:markerCheckHex/2]
	return strings.TrimSuffix(CommitMarker(scope.prNumber, scope.headSHA), " -->") + "-" + hex.EncodeToString(sum) + " -->"
}

// signedMarkers：这个提交组的标记在每一把密钥下的样子。认评论时要逐把对一遍：换密钥期间平台上既有旧密钥签的评论，
// 也有新密钥签的。
func (s *commentSigner) signedMarkers(scope markerScope) []string {
	out := make([]string, len(s.keys))
	for i := range s.keys {
		out[i] = s.signedMarker(scope, i)
	}
	return out
}

// signedIdentity：发到真的托管平台上的合并请求用这一套——作者得是接入层自己的账号，标记还得带着算得出来的校验值。
// 两样各管一头：校验值说明这段标记是接入层算出来的、并且只对这一个提交组有效（标记的文字谁都能抄）；作者说明这条
// 评论是接入层专用的那个账号发的（算校验值的密钥，配置 webhook 的那一端也知道）。login 是接入层自己的账号在平台上的用户名。
func signedIdentity(scope markerScope, login string, signer *commentSigner) commentIdentity {
	markers := signer.signedMarkers(scope)
	// 带着这个提交组的标记（哪一把密钥签的都算——换密钥期间新旧并存的评论都在）、并且作者是自己的账号
	owns := func(c map[string]any) bool {
		if commentAuthor(c) != login {
			return false
		}
		body := pyStr(or(c["body"], ""))
		for _, m := range markers {
			if strings.Contains(body, m) {
				return true
			}
		}
		return false
	}
	return commentIdentity{
		marker: markers[0],
		find: func(comments []map[string]any) map[string]any {
			for _, c := range comments {
				// 没有整数 id 的改不了，不算（宁可重发一条新的，也不要在 PATCH 时才炸）
				if _, ok := evInt(c, "id"); ok && owns(c) {
					return c
				}
			}
			return nil
		},
		owns: owns,
	}
}

// 一次构建现在处在哪一类。
const (
	kindQueued  = "queued"
	kindRunning = "running"
	kindWaiting = "waiting" // action_required：fork PR / 首次贡献者 / 无写权限的 PR 要先放行才运行
	kindFinal   = "final"
)

// runKind：控制面的 run（或账本里记的最后状态，见 runStateOf）→ 上面四类。
func runKind(run map[string]any) string {
	status, _ := run["status"].(string)
	switch {
	case PhaseOf(status, run["conclusion"]) == PhaseFinal:
		return kindFinal
	case status == "action_required":
		return kindWaiting
	case status == "in_progress":
		return kindRunning
	}
	return kindQueued
}

// tally：总览行要用的几个数。
type tally struct {
	passed, failed, unknown   int // 已结束：成功 / 失败（含超时、启动失败）/ 结论认不出来
	pending, running, waiting int // 没结束：排队或运行中（其中运行中的）/ 等待确认
	skipped, cancelled        int // 已结束：跳过 / 取消
}

func (t tally) total() int {
	return t.passed + t.failed + t.unknown + t.pending + t.waiting + t.skipped + t.cancelled
}

// tallyOf：数一遍。
func tallyOf(runs []map[string]any) (t tally) {
	for _, run := range runs {
		switch runKind(run) {
		case kindFinal:
			conclusion, _ := run["conclusion"].(string)
			switch conclusion {
			case "success":
				t.passed++
			case "skipped":
				t.skipped++
			case "cancelled":
				t.cancelled++
			case "failure", "timed_out", "startup_failure":
				t.failed++
			default:
				t.unknown++ // 没有结论，或结论不认识：不能算它通过
			}
		case kindWaiting:
			t.waiting++
		case kindRunning:
			t.pending++
			t.running++
		default:
			t.pending++
		}
	}
	return t
}

// level：整组的等级。组里的构建全部结束才算「已完成」；否则有运行中的算「运行中」，都在排队（含等待确认）算「排队中」。
func (t tally) level() int {
	if t.total() == 0 {
		return LevelQueued // 列表是空的（正常走不到）：别把评论锁成「已完成」
	}
	if t.pending == 0 && t.waiting == 0 {
		return LevelFinal
	}
	if t.running > 0 {
		return LevelRunning
	}
	return LevelQueued
}

// overview：总览行——先说最要紧的，再跟上各类的数目。次序：有失败先说失败（同时写明成功几个）；其次结论认不出来的；
// 其次还有没跑完的（「检查进行中」）；其次等待确认；都结束了再看是通过、被取消还是被跳过。
// 「通过」的口径同 GitHub 对必需检查的口径（skipped 也算通过的状态），所以「全部通过」后面会带上跳过了几个。
func (t tally) overview() string {
	var head, own string
	drop := map[string]bool{}
	switch {
	case t.total() == 0:
		return "— 没有检查"
	case t.failed > 0:
		head, drop["failed"] = fmt.Sprintf("❌ %d 个失败", t.failed), true
	case t.unknown > 0:
		head, drop["unknown"] = fmt.Sprintf("❔ %d 个结果未知", t.unknown), true
	case t.pending > 0:
		head, own = "⏳ 检查进行中", "pending"
	case t.waiting > 0:
		head, own = "⏳ 等待确认", "waiting"
	case t.passed == 0 && t.cancelled > 0 && t.skipped == 0:
		head, drop["cancelled"] = "🚫 全部已取消", true
	case t.passed == 0 && t.cancelled > 0:
		head = "🚫 全部已取消或已跳过"
	case t.passed == 0:
		head, drop["skipped"] = "➖ 全部已跳过", true
	case t.cancelled > 0:
		head = fmt.Sprintf("⚠️ %d 个成功，%d 个已取消", t.passed, t.cancelled)
		drop["passed"], drop["cancelled"] = true, true
	default:
		head, own = "✅ 全部通过", "passed"
	}
	var parts []string
	last := ""
	for _, c := range [...]struct {
		name  string
		count int
		word  string
	}{
		{"passed", t.passed, "成功"}, {"failed", t.failed, "失败"}, {"unknown", t.unknown, "结果未知"},
		{"pending", t.pending, "进行中"}, {"waiting", t.waiting, "等待确认"},
		{"skipped", t.skipped, "已跳过"}, {"cancelled", t.cancelled, "已取消"},
	} {
		if c.count == 0 || drop[c.name] {
			continue
		}
		parts = append(parts, fmt.Sprintf("%d 个%s", c.count, c.word))
		last = c.name
	}
	if len(parts) == 1 && last == own {
		parts = nil // 「检查进行中 · 3 个进行中」这种后面只剩自己那一个数目的，数目不重复写
	}
	if len(parts) == 0 {
		return head
	}
	return head + " · " + strings.Join(parts, " · ")
}

// waitingNote：有构建在等放行时，总览行下面的一句说明。
const waitingNote = "等待确认：fork 仓库的合并请求 / 首次贡献者 / 无写权限的 PR 不自动运行，放行后才开始。"

// RenderCommit：一个提交的那条评论的正文（不含 marker）。runs 是这个提交上每个 workflow 最近的一次构建，按 workflow
// 路径排好序；每一项是控制面 GET /v1/runs/{id} 的形状（至少带 workflow_path / run_id / run_number / status /
// conclusion / started_at / completed_at）。publicBaseURL 空时 workflow 名不放链接。
func RenderCommit(headSHA string, runs []map[string]any, publicBaseURL string) string {
	head := "**OHPCD CI**"
	if headSHA != "" {
		head += " · `" + trunc(headSHA, 10) + "`"
	}
	if title := commitTitle(runs); title != "" {
		head += " · " + title
	}
	t := tallyOf(runs)
	lines := []string{head, "", t.overview()}
	if t.waiting > 0 {
		lines = append(lines, "", waitingNote)
	}
	if len(runs) > 0 {
		lines = append(lines, "", "| 工作流 | 状态 | 耗时 |", "|---|---|---|")
		for _, run := range runs {
			lines = append(lines, fmt.Sprintf("| %s | %s | %s |",
				workflowCell(run, publicBaseURL), statusCell(run), seconds(run["started_at"], run["completed_at"])))
		}
	}
	return strings.Join(lines, "\n")
}

// commitTitle：提交的标题——取第一份带了 display_title 的构建上的。
func commitTitle(runs []map[string]any) string {
	for _, run := range runs {
		if truthy(run["display_title"]) {
			return pyStr(run["display_title"])
		}
	}
	return ""
}

// workflowCell：workflow 的路径加构建编号。配了公网地址前缀时链到门户的「按构建编号跳转」页
// `<前缀>/runs/<run_id>`——接入层手里没有仓库编号，拼不出带仓库编号的详情页地址，门户按编号查到仓库后再跳过去。
func workflowCell(run map[string]any, publicBaseURL string) string {
	path := pyStr(or(run["workflow_path"], ""))
	cell := "`" + path + "`"
	if publicBaseURL != "" {
		cell = fmt.Sprintf("[%s](%s/runs/%s)", path, strings.TrimRight(publicBaseURL, "/"), pyStr(run["run_id"]))
	}
	if truthy(run["run_number"]) {
		cell += " #" + pyStr(run["run_number"])
	}
	return cell
}

// statusCell：状态一栏。已结束的给结论（图标与文字同旧版）；没结束的按类别给。
func statusCell(run map[string]any) string {
	switch runKind(run) {
	case kindFinal:
		return conclusionCell(run["conclusion"])
	case kindWaiting:
		return "⏳ 等待确认"
	case kindRunning:
		return "🏃 运行中"
	}
	return "⏳ 排队中"
}

// commentLevel：评论正文里的等级标记（<!-- LVL:n -->）。没有标记按 -1（旧网关发的那种）；数大到溢出按「很高」算。
func commentLevel(body string) int {
	found := levelRe.FindStringSubmatch(body)
	if len(found) < 2 {
		return -1
	}
	if n, err := strconv.ParseInt(found[1], 10, 32); err == nil {
		return int(n)
	}
	return int(^uint(0) >> 1)
}

// commentWith：评论里带这个 marker 的第一条。没有整数 id 的改不了，不算（宁可重发一条新的，也不要在 PATCH 时才炸）。
// 只凭标记认，所以只用来**找**旧版留下的评论；找到以后改不改，还要过 commentIdentity.owns 那一道。
func commentWith(comments []map[string]any, marker string) map[string]any {
	for _, c := range comments {
		if _, ok := evInt(c, "id"); !ok {
			continue
		}
		if strings.Contains(pyStr(or(c["body"], "")), marker) {
			return c
		}
	}
	return nil
}

// upsertListed：upsertOwn 里只凭标记认的那一种——钉住这部分行为的测试用。接入层自己走 upsertOwn。
func upsertListed(ctx context.Context, forge Forge, repo string, prNumber int64, comments []map[string]any, marker, body string, level int, mayBeStale bool) (string, error) {
	return upsertOwn(ctx, forge, repo, prNumber, comments, markerIdentity(marker), body, level, mayBeStale)
}

// upsertOwn：一个提交组的那条评论。comments 是这个合并请求当前的评论（调用方已经列过——还要用它们认旧版留下的
// 那类评论）；identity 说的是哪一条算接入层自己以前发的（commentIdentity：平台上按作者 + 带校验值的标记认，认不出来
// 的评论不动，照常另发一条新的）。→ posted（新发一条）/ updated（原地改）/ unchanged（平台上已经是这份正文：不发请求）/
// skipped（这一次的正文可能过时，而平台上那条的等级更高：不让覆盖）。平台侧错误原样返回。
//
// 整组的等级会起也会落（一个构建跑完了、其余的还在排队：运行中 → 排队中），重新运行以后还会从「已完成」回到「进行中」，
// 所以等级低的照样要改——评论每次都是按组里全部构建在控制面上的当前状态重新渲染的，低了也是现状。
// 只有一种情况不改：mayBeStale——这次渲染时有构建的状态控制面答不出来、拿账本里的旧状态顶了数（见 peerState），
// 那样算出来的低等级可能不是现状，平台上等级更高的那条留着。
func upsertOwn(ctx context.Context, forge Forge, repo string, prNumber int64, comments []map[string]any, identity commentIdentity, body string, level int, mayBeStale bool) (string, error) {
	existing := identity.find(comments)
	full := WithMarkers(body, identity.marker, level)
	if existing == nil {
		if _, err := forge.PostPRComment(ctx, repo, prNumber, full); err != nil {
			return "", err
		}
		return "posted", nil
	}
	old := pyStr(or(existing["body"], ""))
	if old == full {
		return "unchanged", nil
	}
	if mayBeStale && commentLevel(old) > level {
		return "skipped", nil
	}
	id, _ := evInt(existing, "id")
	if _, err := forge.UpdatePRComment(ctx, repo, prNumber, id, full); err != nil {
		return "", err
	}
	return "updated", nil
}

// latestPerWorkflow：每个 workflow 只留最近的一次构建——构建编号最大的那一次；编号相同（或都没编号）时后建的算最近。
// rows 按建立顺序给（账本里的 rowid 顺序）。结果按 workflow 路径排序。
func latestPerWorkflow(rows []*Run) []*Run {
	latest := map[string]*Run{}
	for _, row := range rows {
		if cur, ok := latest[row.WorkflowPath]; !ok || runRank(cur) <= runRank(row) {
			latest[row.WorkflowPath] = row
		}
	}
	out := make([]*Run, 0, len(latest))
	for _, row := range latest {
		out = append(out, row)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].WorkflowPath < out[j].WorkflowPath })
	return out
}

// runRank：比「哪个更近」用的数——构建编号；没编号的排在有编号的前面（算更早）。
func runRank(row *Run) int64 {
	if row.RunNumber == nil {
		return -1
	}
	return *row.RunNumber
}

// runStateOf：账本里的一行 → 一份最小的 run 状态（控制面答不出来的时候拿它顶上）。
func runStateOf(row *Run) map[string]any {
	run := map[string]any{"run_id": row.RunID, "workflow_path": row.WorkflowPath}
	if row.RunNumber != nil {
		run["run_number"] = *row.RunNumber
	}
	if row.Status != nil {
		run["status"] = *row.Status
	}
	if row.Conclusion != nil {
		run["conclusion"] = *row.Conclusion
	}
	return run
}
