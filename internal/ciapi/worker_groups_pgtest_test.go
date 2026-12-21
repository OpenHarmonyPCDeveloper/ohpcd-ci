package ciapi_test

import (
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	pgx "github.com/jackc/pgx/v5"
	"net/http"
	"strings"
	"testing"
)

// 从内核的 worker_groups_pgtest_test.go 挪来（归本功能包的测试，经接口层走 HTTP、真库）。

const (
	wgBase       = "/v1/worker-groups"
	wgNoSuchUUID = "00000000-0000-4000-8000-000000000000"
	wgSHA        = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	wgGrouped = `
on: push
jobs:
  build:
    runs-on: {group: Team A}
    steps:
      - run: make build
  gated:
    needs: build
    runs-on: {group: no-such-team}
    steps:
      - run: make test
  after:
    needs: gated
    runs-on: ubuntu-latest
    steps:
      - run: make publish
`
	wgUngranted = "on: push\njobs:\n  a:\n    runs-on: {group: Builders}\n    steps:\n      - run: echo\n"
	wgHello     = "on: push\njobs:\n  hello:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo\n"
)

// newGroupEnv：验收套件的环境，停在「租户还没有默认组」。
func newGroupEnv(t *testing.T) *apitest.Env {
	t.Helper()
	return newCIEnvOpts(t, apitest.Options{Env: nil, EnsureTenant: false})
}

// wgAddGroup：管理员新建一个组（over 并进请求体）。
func wgAddGroup(e *apitest.Env, name string, over *py.OD) *py.OD {
	e.T.Helper()
	return apitest.OD(e.T, e.OK(e.Call(http.MethodPost, wgBase, e.UserHeaders(apitest.Admin), runWith(py.NewOD("name", name), over)), 200),
		"新建的工位组")
}

// wgNewTenant：建一个租户（ensure_tenant），返回 tenant_id。
func wgNewTenant(e *apitest.Env, name string) string {
	e.T.Helper()
	id, err := pgtest.Run(e.DB, func(tx pgx.Tx) (string, error) {
		return e.Svc.Registry.EnsureTenant(e.Ctx, tx, name)
	})
	e.DB.Must(err)
	return id
}

// wgNewRepo：登记一个仓库（接入平台 atomgit），返回 repo_id。
func wgNewRepo(e *apitest.Env, fullName, tenantID string) string {
	e.T.Helper()
	id, err := pgtest.Run(e.DB, func(tx pgx.Tx) (string, error) {
		repo, err := e.Svc.Registry.UpsertRepository(e.Ctx, tx, tenantID, "atomgit", fullName, "wg-test")
		if err != nil {
			return "", err
		}
		return repo.RepoID, nil
	})
	e.DB.Must(err)
	return id
}

// wgJoin：签一张票据并登记工位（slots 个并发位）。groupID 为空时票据不指定组，工位进租户的默认组。
func wgJoin(e *apitest.Env, hostname, groupID string, slots int) *apitest.Worker {
	e.T.Helper()
	var over *py.OD
	if groupID != "" {
		over = py.NewOD("worker_group_id", groupID)
	}
	data := wgRegisterWith(e, apitest.Str(wgTicket(e, over), "secret"), hostname, slots)
	return &apitest.Worker{Env: e, WorkerID: apitest.Str(data, "worker_id"), Token: apitest.Str(data, "worker_token"),
		Hostname: hostname, Isolation: "strong"}
}

// wgText：只取一行一列的文本（uuid 这些先在 SQL 里 ::text）。
func wgText(e *apitest.Env, sql, what string, args ...any) string {
	e.T.Helper()
	rows := e.Values(sql, args...)
	if len(rows) != 1 || len(rows[0]) != 1 {
		e.T.Fatalf("%s：应当只有一行，得到 %d 行", what, len(rows))
	}
	text, ok := rows[0][0].(string)
	if !ok {
		e.T.Fatalf("%s 不是文本：%T", what, rows[0][0])
	}
	return text
}

// wgRunBody：POST /v1/runs 的请求体——按「托管平台 + 仓库名」建 run。
func wgRunBody(e *apitest.Env, content, fullName string, over *py.OD) *py.OD {
	return runWith(py.NewOD("repo", py.NewOD("provider", "atomgit", "full_name", fullName), "event", wgPush(e),
		"workflow", py.NewOD("path", ".github/workflows/ci.yml", "content", content)), over)
}

// wgNewRun：管理员建一个 run；返回 run（与详情同一形状）。
func wgNewRun(e *apitest.Env, content, fullName string, over *py.OD) *py.OD {
	e.T.Helper()
	data := apitest.OD(e.T, e.OK(e.Call(http.MethodPost, "/v1/runs", e.UserHeaders(apitest.Admin), wgRunBody(e, content, fullName, over)), 200),
		"建 run 的应答")
	if apitest.Val(data, "created") != true {
		e.T.Fatalf("run 没有建出来：%s", py.Repr(data))
	}
	run := apitest.OD(e.T, apitest.Val(data, "run"), "run")
	if len(apitest.List(e.T, run, "jobs")) == 0 {
		// 没有任何作业 = 工作流没编译过（startup_failure）：把 run 行拿出来看原因
		rows := e.Values("SELECT (to_jsonb(r) - 'event')::text FROM runs r WHERE run_id = $1",
			pgtest.MustUUID(e.T, apitest.Str(run, "run_id")))
		e.T.Fatalf("run 没有任何作业：%v", rows)
	}
	return run
}

func wgJob(t *testing.T, run *py.OD, key string) *py.OD {
	t.Helper()
	return runByID(t, run)[key]
}

// wgRunTenant：(这次构建的租户, 仓库编号)。
func wgRunTenant(e *apitest.Env, runID string) []string {
	e.T.Helper()
	rows := e.Values("SELECT tenant_id::text, repo_id::text FROM runs WHERE run_id = $1", pgtest.MustUUID(e.T, runID))
	if len(rows) != 1 {
		e.T.Fatalf("run %s 应当只有一行，得到 %d 行", runID, len(rows))
	}
	return []string{rows[0][0].(string), rows[0][1].(string)}
}

// wgRegistrations：登记了这个仓库的租户（按登记先后）。
func wgRegistrations(e *apitest.Env, fullName string) []string {
	e.T.Helper()
	rows := e.Values("SELECT tenant_id::text FROM repositories WHERE provider = 'atomgit' AND full_name = $1 ORDER BY created_at",
		fullName)
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		out = append(out, row[0].(string))
	}
	return out
}

func TestWG7_RunsOnGroup(t *testing.T) {
	e := newGroupEnv(t)
	// 这个组对全部仓库开放：仓库是建 run 时才登记的，没法事先授权
	team := wgAddGroup(e, "Team A", py.NewOD("visibility", "all"))
	outside := wgJoin(e, "wg-run-outside", "", 4)
	inside := wgJoin(e, "wg-run-inside", apitest.Str(team, "group_id"), 4)
	run := wgNewRun(e, wgGrouped, "acme/grouped", nil)
	build := wgJob(t, run, "build")
	apitest.Want(t, "build 的组", apitest.Str(build, "runs_on_group"), "Team A")
	if apitest.Str(build, "task_id") == "" {
		t.Fatalf("build 应当有任务：%s", py.Repr(build))
	}
	gated := wgJob(t, run, "gated")
	apitest.Want(t, "gated 的组", apitest.Str(gated, "runs_on_group"), "no-such-team")
	apitest.Want(t, "gated 的状态", apitest.Str(gated, "status"), "waiting")
	apitest.Want(t, "gated 还没有任务", apitest.Val(gated, "task_id"), nil)
	stored := e.Values("SELECT worker_group_id::text, repo_id::text FROM tasks WHERE task_id = $1",
		pgtest.MustUUID(t, apitest.Str(build, "task_id")))
	if len(stored) != 1 {
		t.Fatalf("build 的任务应当只有一行，得到 %d 行", len(stored))
	}
	apitest.Want(t, "任务行上的组", stored[0][0], apitest.Str(team, "group_id"))
	apitest.Want(t, "任务行上的仓库", stored[0][1], apitest.Str(run, "repo_id"))

	// 不在这个组里的工位领不到它；组里的工位能领
	if got := outside.Claim(); got != nil {
		t.Fatalf("组外的工位不该领到 build，领到了 %s", got.TaskID)
	}
	got := inside.Claim()
	if got == nil || got.TaskID != apitest.Str(build, "task_id") {
		t.Fatalf("组里的工位应当领到 %s，得到 %+v", apitest.Str(build, "task_id"), got)
	}
	runFinish(e, inside, got)

	// build 成功之后 gated 才排到：它写的组不存在，这个作业直接失败，下游作业跳过
	run = runDetail(e, apitest.Str(run, "run_id"), apitest.Admin)
	gated = wgJob(t, run, "gated")
	apitest.Want(t, "gated 的状态", apitest.Str(gated, "status"), "completed")
	apitest.Want(t, "gated 的结论", apitest.Str(gated, "conclusion"), "failure")
	apitest.Want(t, "gated 的错误", apitest.Str(gated, "error"), "jobs.gated.runs-on.group 指定的工位组不存在: no-such-team")
	apitest.Want(t, "gated 始终没有任务", apitest.Val(gated, "task_id"), nil)
	apitest.Want(t, "after 的结论", apitest.Str(wgJob(t, run, "after"), "conclusion"), "skipped")
	apitest.Want(t, "build 的结论", apitest.Str(wgJob(t, run, "build"), "conclusion"), "success")
	apitest.Want(t, "run 的状态", apitest.Str(run, "status"), "completed")
	apitest.Want(t, "run 的结论", apitest.Str(run, "conclusion"), "failure")

	// 组存在、但只对选定的仓库开放而仓库不在其中：同样失败并写明原因
	builders := wgAddGroup(e, "Builders", nil)
	run = wgNewRun(e, wgUngranted, "acme/ungranted", nil)
	failed := wgJob(t, run, "a")
	apitest.Want(t, "a 的结论", apitest.Str(failed, "conclusion"), "failure")
	apitest.Want(t, "a 没有任务", apitest.Val(failed, "task_id"), nil)
	apitest.Want(t, "a 的错误", apitest.Str(failed, "error"), "jobs.a.runs-on.group 工位组 Builders 只对选定的仓库开放，这个仓库不在其中")
	left := e.Scalar("SELECT count(*) FROM tasks WHERE worker_group_id = $1", pgtest.MustUUID(t, apitest.Str(builders, "group_id")))
	apitest.Want(t, "带这个组的任务数", left, int64(0))
}

func TestWG8_RunsFollowTheRepositoryRegistration(t *testing.T) {
	e := newGroupEnv(t)
	admin := e.UserHeaders(apitest.Admin)
	other := wgNewTenant(e, "wg-other")
	third := wgNewTenant(e, "wg-third")

	// 别的租户登记了这个仓库：接入层不带租户送来的事件挂到已有的登记上，不再重复登记
	shared := wgNewRepo(e, "acme/shared", other)
	run := wgNewRun(e, wgHello, "acme/shared", nil)
	apitest.Want(t, "这次构建的租户与仓库", wgRunTenant(e, apitest.Str(run, "run_id")), []string{other, shared})
	apitest.Want(t, "登记了这个仓库的租户", wgRegistrations(e, "acme/shared"), []string{other})

	// 指明了租户：必须是登记了这个仓库的那一家
	e.Fail(e.Call(http.MethodPost, "/v1/runs", admin, wgRunBody(e, wgHello, "acme/shared", py.NewOD("tenant_id", apitest.DefaultTenant))),
		422, "validation_error")
	named := wgNewRun(e, wgHello, "acme/shared", py.NewOD("tenant_id", other))
	apitest.Want(t, "指明租户的构建", wgRunTenant(e, apitest.Str(named, "run_id")), []string{other, shared})

	// 两家都登记了：默认租户优先
	mine := wgNewRepo(e, "acme/shared", apitest.DefaultTenant)
	run = wgNewRun(e, wgHello, "acme/shared", nil)
	apitest.Want(t, "两家都登记后的构建", wgRunTenant(e, apitest.Str(run, "run_id")), []string{apitest.DefaultTenant, mine})

	// 谁都没登记：在默认租户下登记
	run = wgNewRun(e, wgHello, "acme/fresh", nil)
	fresh := wgText(e, "SELECT repo_id::text FROM repositories WHERE provider = 'atomgit' AND full_name = $1 AND tenant_id = $2",
		"默认租户登记的仓库", "acme/fresh", pgtest.MustUUID(t, apitest.DefaultTenant))
	apitest.Want(t, "没登记过的仓库的构建", wgRunTenant(e, apitest.Str(run, "run_id")), []string{apitest.DefaultTenant, fresh})
	apitest.Want(t, "登记的租户", wgRegistrations(e, "acme/fresh"), []string{apitest.DefaultTenant})

	// 登记在两家租户下、默认租户都不在：不猜，拒绝；指明租户后照建
	wgNewRepo(e, "acme/dual", other)
	theirs := wgNewRepo(e, "acme/dual", third)
	refused := e.Fail(e.Call(http.MethodPost, "/v1/runs", admin, wgRunBody(e, wgHello, "acme/dual", nil)), 422, "validation_error")
	if !strings.Contains(apitest.Str(refused, "message"), "多个租户") {
		t.Errorf("拒绝的理由应当提到多个租户：%s", py.Repr(refused))
	}
	chosen := wgNewRun(e, wgHello, "acme/dual", py.NewOD("tenant_id", third))
	apitest.Want(t, "指明租户后的构建", wgRunTenant(e, apitest.Str(chosen, "run_id")), []string{third, theirs})
}
