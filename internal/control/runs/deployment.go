package runs

// 部署保护（环境的规则）。
//
// 写了 environment 的作业在依赖齐了之后、派任务之前先过这个环境的保护规则（GitHub「Deployment protection
// rules」，设计说明见 docs/adr/005-run-orchestration.md 的 D13 / D14）：通过了才派任务（deploymentGate，在
// deployment_gate.go）。作业在等规则时保持 waiting，进展记在作业行的 deployment 里（JSON 形状）：
//
//	{environment, env_id, state, since[, timer_started_at], reviews: [{user, state, comment, at}]
//	 [, bypass: {user, comment, at}]}
//
// state：waiting_review（等必需的审查者批准）/ waiting_timer（审查已通过或没有审查者，等计时器）/
// rejected（被审查者拒绝，下一轮推进时作业记失败）/ passed（规则全部通过，作业已派出去）
//
// 由作业级 uses 展开出来的作业按「顶层工作流里那个调用方作业」分组（callerGroups）：矩阵调用方的 max-parallel
// 与 fail-fast 都按组算。待审的部署（审查 / 绕过）在 deployment_pending.go。

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/scheduler"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// deploymentWaiting：作业在等环境的保护规则的两种进展。
var deploymentWaiting = []string{"waiting_review", "waiting_timer"}

// deploymentReviewTimeout：等审查的时间上限（GitHub：If a job is not approved
// within 30 days, it will automatically fail.）。
const deploymentReviewTimeout = domain.EnvReviewTimeout

// ─────────────────────────────────────────────────────────────
// deployment（JSON 形状的字典）的小工具
// ─────────────────────────────────────────────────────────────

// odOf：isinstance(v, dict)——是字典就是它，否则（含 nil）是 nil。
func odOf(v any) *py.OD {
	od, _ := v.(*py.OD)
	return od
}

// odDict：值模型里的字典取出来；不是（或没有）就是 nil。
func odDict(v any) *Dict {
	d, _ := v.(*Dict)
	return d
}

// dGetOrNil：dGet 不认 nil 的字典：d 为 nil 时得 nil。
func dGetOrNil(d *Dict, key string) any {
	if d == nil {
		return nil
	}
	return dGet(d, key)
}

// odText：d.get(key) 与字符串比较时取的值：是字符串才是它，否则是空串（Python 里别的类型 == "…" 为 False）。
func odText(od *py.OD, key string) string {
	if od == nil {
		return ""
	}
	text, _ := od.Vals[key].(string)
	return text
}

// odList：列表形状的值，没有就是空的；不是列表就是空的。
func odList(od *py.OD, key string) []any {
	if od == nil {
		return nil
	}
	items, _ := od.Vals[key].([]any)
	return items
}

// withKey：{**od, key: value}——按原键序复制一份再改一个键（已有的键原位替换，新键排在后面）。
func withKey(od *py.OD, key string, value any) *py.OD {
	out := odClone(od)
	out.Set(key, value)
	return out
}

// deploymentValue：作业的 deployment（空对象与没有都是 nil）。
func deploymentValue(j *jobRow) any {
	if od := odOf(j.deployment); od != nil && len(od.Keys) > 0 {
		return od
	}
	return nil
}

// deploymentEqual：job.get("deployment") != state 里那个 != 的反面——Python 的字典比较比的是内容。
// 两侧都按同一种写法序列化之后比。
func deploymentEqual(stored any, state *py.OD) bool {
	od := odOf(stored)
	if od == nil || state == nil {
		return od == state
	}
	left, errLeft := jsonText(od)
	right, errRight := jsonText(state)
	return errLeft == nil && errRight == nil && left == right
}

// isProtected：_is_protected——有作业在等环境的保护规则（jobs 是 jobDict 给的形状；不给作业明细时为 false）。
func isProtected(jobs []any) bool {
	for _, item := range jobs {
		j := odOf(item)
		if j == nil {
			continue
		}
		state := odOf(j.Vals["deployment"])
		if state == nil || !containsString(deploymentWaiting, odText(state, "state")) {
			continue
		}
		if odText(j, "status") == "waiting" {
			return true
		}
	}
	return false
}

// isoText：iso(时间) 的字符串形式。
func isoText(t time.Time) string {
	text := scheduler.ISO(&t)
	return *text
}

// ─────────────────────────────────────────────────────────────
// 按调用方作业分组
// ─────────────────────────────────────────────────────────────

// jobGroups：按首次出现的顺序排好的作业分组 {键: [作业行]}。输出顺序就是这个先后，所以这里不直接用 map 遍历。
type jobGroups struct {
	keys    []string
	members map[string][]*jobRow
}

func newJobGroups() *jobGroups {
	return &jobGroups{members: map[string][]*jobRow{}}
}

func (g *jobGroups) add(key string, job *jobRow) {
	if _, seen := g.members[key]; !seen {
		g.keys = append(g.keys, key)
	}
	g.members[key] = append(g.members[key], job)
}

func (g *jobGroups) has(key string) bool {
	_, ok := g.members[key]
	return ok
}

// only：只留键在 allowed 里的那几组，次序不变。
func (g *jobGroups) only(allowed map[string]bool) *jobGroups {
	out := newJobGroups()
	for _, key := range g.keys {
		if allowed[key] {
			out.keys = append(out.keys, key)
			out.members[key] = g.members[key]
		}
	}
	return out
}

// callerGroups：由作业级 uses 展开出来的作业，按「顶层工作流里那个调用方作业」分组：矩阵
// 调用方每个组合一组（键如 deploy[1]），其余一个调用方一组（键如 deploy）。
func callerGroups(jobs []*jobRow) (*jobGroups, error) {
	groups := newJobGroups()
	for _, job := range jobs {
		spec, err := job.jobSpec()
		if err != nil {
			return nil, err
		}
		if outer := OuterCaller(spec); outer != nil {
			groups.add(pyStr(dGet(outer, "key")), job)
		}
	}
	return groups, nil
}

// combinationStarted：一个组合已经开始、还没有结束：它里面有作业排着队、在跑，或者
// 已经结束了几个、还有等着的。
func combinationStarted(members []*jobRow) bool {
	started, open := false, false
	for _, j := range members {
		if j.status != "waiting" {
			started = true
		}
		if j.status != "completed" {
			open = true
		}
	}
	return started && open
}

// combinationsRunning：同一个调用方作业（矩阵调用方）下，已经开始、还没有结束的
// 组合数，不含 combo 自己。
func combinationsRunning(groups *jobGroups, combo string) int {
	base, _, _ := strings.Cut(combo, "[")
	running := 0
	for _, key := range groups.keys {
		other, _, _ := strings.Cut(key, "[")
		if key != combo && other == base && combinationStarted(groups.members[key]) {
			running++
		}
	}
	return running
}

// combinationFailed：矩阵调用方的一个组合是否以失败收尾（它开了 fail-fast，且有作业
// 失败——自己不是 continue-on-error 的那种）。
func combinationFailed(members []*jobRow) (bool, error) {
	if len(members) == 0 {
		return false, nil
	}
	spec, err := members[0].jobSpec()
	if err != nil {
		return false, err
	}
	outer := OuterCaller(spec)
	if outer == nil || !pyTruth(dGetOrNil(odDict(dGet(outer, "strategy")), "fail-fast")) {
		return false, nil
	}
	for _, job := range members {
		if job.status != "completed" {
			continue
		}
		result, err := downstreamResult(job)
		if err != nil {
			return false, err
		}
		if containsString(failedConclusions, result) {
			return true, nil
		}
	}
	return false, nil
}

// ─────────────────────────────────────────────────────────────
// 进展的读写
// ─────────────────────────────────────────────────────────────

// deploymentRef：部署的分支规则拿去比对的 ref：同 GitHub 的 GITHUB_REF。push / 定时 /
// 手动触发是事件里的完整 ref；pull_request 触发的事件没带 ref，按 GitHub 的写法是 refs/pull/<号>/merge；
// 都没有时退回头分支的完整 ref。
func deploymentRef(run *runRow, github *Dict) string {
	if ref := orEmptyText(dGet(github, "ref")); ref != "" {
		return ref
	}
	if run.eventName == "pull_request" {
		if event := odOf(run.event); event != nil {
			if number, ok := event.Get("pull_number"); ok && typeIsInt(number) {
				return fmt.Sprintf("refs/pull/%s/merge", pyStr(number))
			}
		}
	}
	if run.headRef != "" {
		return "refs/heads/" + run.headRef
	}
	return ""
}

// deploymentTime：进展里记的时间（iso 的写法）；读不出来是 nil。
func deploymentTime(value any) *time.Time {
	text, ok := value.(string)
	if !ok {
		return nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return nil
	}
	return &parsed
}

// setDeployment：把作业在保护规则上的进展写回作业行。第一次等上去时顺带把 run 记为
// 已开始：从这时起它占着自己的并发组（同 GitHub：等审查的运行算在进行中，同组的下一个要等它）。
func (s *Service) setDeployment(ctx context.Context, tx pgx.Tx, run *runRow, job *jobRow, state *py.OD) error {
	text, err := jsonText(state)
	if err != nil {
		return err
	}
	if err := exec(ctx, tx, setDeploymentStmt, map[string]any{
		"job_id": job.jobID, "deployment": text,
	}); err != nil {
		return err
	}
	job.deployment = state
	if run.startedAt == nil {
		if err := exec(ctx, tx, touchRunStmt, map[string]any{"run_id": run.runID}); err != nil {
			return err
		}
		started := s.now().UTC()
		run.startedAt = &started
	}
	return nil
}

// envUUID：按编号取环境服务要的 UUID。进展里的 env_id 是自己写进去的，形状稳定；万一不对按内部错误上抛。
func envUUID(envID string) (control.UUID, error) {
	id, err := control.ParseUUID(envID)
	if err != nil {
		return control.UUID{}, &py.InternalError{Kind: "ValueError", Msg: "作业的 deployment 里的 env_id 不是 UUID: " + envID}
	}
	return id, nil
}

// refRulesOf：envs.branch_rules 给的规则行 → ref_allowed 要的形状。
func refRulesOf(rules []*py.OD) []domain.EnvRefRule {
	out := make([]domain.EnvRefRule, 0, len(rules))
	for _, rule := range rules {
		out = append(out, domain.EnvRefRule{RefType: odText(rule, "ref_type"), Pattern: odText(rule, "pattern")})
	}
	return out
}
