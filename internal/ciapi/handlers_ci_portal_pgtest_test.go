package ciapi_test

// 门户「持续集成」入口的接口（ADR-008 的 D4–D8）的 HTTP 用例：成员名单、GET /v1/me、对外展示、匿名只读、负责人签发的
// 登记票据，以及已登录的用户被拒时的 authz_denied 审计。服务层的对应用例在 repos 包的 members_pgtest_test.go。
// 每个测试证明什么写在它的开头。夹具沿用 manual_dispatch（newMDEnv：假接入层可以应答「仓库在托管平台上是不是公开」）。

import (
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/storage"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	pgx "github.com/jackc/pgx/v5"
	"net/http"
	"strconv"
	"strings"
	"testing"
)

// ── 小件 ─────────────────────────────────────────────────────────────────────

// ciSend：以 who 的身份发一条请求（who 空串 = 匿名，不带任何身份）；body 为 nil 时不带请求体。
func ciSend(e *apitest.Env, method, path, who string, body *py.OD) apitest.Resp {
	e.T.Helper()
	var headers map[string]string
	if who != "" {
		headers = e.UserHeaders(ciUser(e, who))
	}
	if body == nil {
		return e.Send(method, path, headers, nil, "")
	}
	return e.Call(method, path, headers, body)
}

// ciUser：给一个还没有令牌的用户签一枚门户令牌，返回用户名。
func ciUser(e *apitest.Env, name string) string {
	e.T.Helper()
	if _, ok := e.Tokens[name]; !ok {
		e.Tokens[name] = apitest.MakeToken(e.T, name, apitest.PortalSecret, 3600)
	}
	return name
}

func ciBase(repoID string) string { return "/v1/repo-access/" + repoID }

// ciWantKeys：字典的键（连先后次序）恰为 keys。
func ciWantKeys(t *testing.T, what string, od *py.OD, keys ...string) {
	t.Helper()
	if od == nil {
		t.Errorf("%s：应是一个对象，实际不是（应答不是 JSON 对象）", what)
		return
	}
	if len(od.Keys) != len(keys) {
		t.Errorf("%s：键应为 %v，实际 %v", what, keys, od.Keys)
		return
	}
	for i, key := range keys {
		if od.Keys[i] != key {
			t.Errorf("%s：键应为 %v，实际 %v", what, keys, od.Keys)
			return
		}
	}
}

// ciWantRole：角色不够的应答——403 repository_role_insufficient，error 对象里带着需要的那项权限。
func ciWantRole(e *apitest.Env, r apitest.Resp, perm string) {
	e.T.Helper()
	part := apitest.OptOD(r.Body, "error")
	if r.Status != http.StatusForbidden || apitest.Val(r.Body, "ok") != false || part == nil ||
		apitest.Str(part, "code") != "repository_role_insufficient" || apitest.Str(part, "required_permission") != perm {
		e.T.Fatalf("想要 403 repository_role_insufficient（需要 %s），得到 %d %s", perm, r.Status, r.Text)
	}
	for _, key := range []string{"code", "message", "fencing_token"} {
		if _, ok := part.Get(key); !ok {
			e.T.Errorf("error 对象里缺 %q：%s", key, r.Text)
		}
	}
}

// ciWantHidden：不是这个仓库的成员的人看到的应答（hidden），与仓库 / 构建真的不存在时（missing）的状态码、错误码、
// 文案一字不差——文案里的编号换成同一个之后再比。
func ciWantHidden(t *testing.T, what string, hidden, missing apitest.Resp, hiddenID, missingID string) {
	t.Helper()
	for _, r := range []apitest.Resp{hidden, missing} {
		part := apitest.OptOD(r.Body, "error")
		if r.Status != http.StatusNotFound || apitest.Val(r.Body, "ok") != false || part == nil || apitest.Str(part, "code") != "not_found" {
			t.Fatalf("%s：应为 404 not_found，得到 %d %s", what, r.Status, r.Text)
		}
	}
	if strings.Replace(hidden.Text, hiddenID, missingID, 1) != missing.Text {
		t.Fatalf("%s：不是成员的人看到的应答应与对象不存在时一字不差（只差编号）：\n  被隐藏的：%s\n  不存在的：%s",
			what, hidden.Text, missing.Text)
	}
}

// ciIngressAsks：假接入层收到的「这个仓库在托管平台上是不是公开」的请求（POST /v1/repos/source-direct）数。
func ciIngressAsks(fake *mdFakeIngress) int {
	n := 0
	for _, call := range fake.calls {
		if call.method == http.MethodPost && call.path == "/v1/repos/source-direct" {
			n++
		}
	}
	return n
}

// ciAddMember：负责人（accPlain）给仓库加一个成员，断言成功。
func ciAddMember(e *apitest.Env, repoID, username, role string) {
	e.T.Helper()
	e.OK(ciSend(e, http.MethodPost, ciBase(repoID)+"/members", apitest.Plain, py.NewOD("username", username, "role", role)), 200)
}

// ciPublicList：匿名的公开仓库目录里依次出现的仓库全名。
func ciPublicNames(e *apitest.Env) []any {
	e.T.Helper()
	listed := apitest.OD(e.T, e.OK(e.Send(http.MethodGet, "/v1/public/repos", nil, nil, ""), 200), "公开仓库目录")
	return raPick(raItems(e.T, listed), "full_name")
}

// ─────────────────────────────────────────────────────────────
// D4 成员名单
// ─────────────────────────────────────────────────────────────

// TestCIPortal_MemberRoutesFollowRoles：成员名单的几条接口按角色放行——
//   - 申请人（负责人）看名单、加成员；加进去的人带着「谁加的」；已经是成员的不能重复加（用户名不分大小写）→ 409；
//   - 维护者能看名单（can_manage 是 false），加人、改角色、移除都是 403，error 对象里带着需要的权限 members；只读成员同样；
//   - 平台管理员也能改名单；用户名首尾的空白去掉；路径上的用户名不分大小写；
//   - 申请人不能被降级、不能被移除（管理员也不行）→ 409 applicant_is_owner；
//   - 入参不合规格 → 422；匿名 → 401；
//   - 加、改、移各记一条审计（谁、哪个仓库、哪个用户、什么角色）。
func TestCIPortal_MemberRoutesFollowRoles(t *testing.T) {
	e, _ := newMDEnv(t)
	rid := mdConnected(e, apitest.Plain, "org/team")
	members := ciBase(rid) + "/members"
	add := func(who string, body *py.OD) apitest.Resp { return ciSend(e, http.MethodPost, members, who, body) }

	listed := apitest.OD(t, e.OK(ciSend(e, http.MethodGet, members, apitest.Plain, nil), 200), "成员名单")
	ciWantKeys(t, "成员名单", listed, "items", "total", "can_manage")
	apitest.Want(t, "申请人看的名单", raWithout(listed, "items"), py.NewOD("total", apitest.Num(1), "can_manage", true))
	items := raItems(t, listed)
	ciWantKeys(t, "名单里的一项", items[0], "username", "role", "added_by", "added_at", "is_applicant")
	apitest.Want(t, "申请人自己", raWithout(items[0], "added_at"),
		py.NewOD("username", apitest.Plain, "role", "owner", "added_by", apitest.Admin, "is_applicant", true))

	added := apitest.OD(t, e.OK(add(apitest.Plain, py.NewOD("username", "bob", "role", "maintainer")), 200), "新加的成员")
	ciWantKeys(t, "新加的成员", added, "username", "role", "added_by", "added_at", "is_applicant")
	apitest.Want(t, "新加的成员", raWithout(added, "added_at"),
		py.NewOD("username", "bob", "role", "maintainer", "added_by", apitest.Plain, "is_applicant", false))
	e.Fail(add(apitest.Plain, py.NewOD("username", "BOB", "role", "reader")), http.StatusConflict, "member_exists")

	// 维护者、只读成员：能看，不能改
	listed = apitest.OD(t, e.OK(ciSend(e, http.MethodGet, members, mdBob, nil), 200), "维护者看的成员名单")
	apitest.Want(t, "维护者看的名单", raWithout(listed, "items"), py.NewOD("total", apitest.Num(2), "can_manage", false))
	ciWantRole(e, add(mdBob, py.NewOD("username", "carol", "role", "reader")), "members")
	ciWantRole(e, ciSend(e, http.MethodPatch, members+"/bob", mdBob, py.NewOD("role", "reader")), "members")
	ciWantRole(e, ciSend(e, http.MethodDelete, members+"/bob", mdBob, nil), "members")
	ciAddMember(e, rid, "carol", "reader")
	ciWantRole(e, add(mdCarol, py.NewOD("username", "dave", "role", "reader")), "members")
	ciWantRole(e, ciSend(e, http.MethodDelete, members+"/bob", mdCarol, nil), "members")

	// 平台管理员能改；用户名首尾的空白去掉
	trimmed := apitest.OD(t, e.OK(add(apitest.Admin, py.NewOD("username", "  dave  ", "role", "reader")), 200), "管理员加的成员")
	apitest.Want(t, "管理员加的成员", raWithout(trimmed, "added_at"),
		py.NewOD("username", "dave", "role", "reader", "added_by", apitest.Admin, "is_applicant", false))

	// 申请人：不能降级、不能移除
	e.Fail(ciSend(e, http.MethodPatch, members+"/"+apitest.Plain, apitest.Admin, py.NewOD("role", "reader")),
		http.StatusConflict, "applicant_is_owner")
	e.Fail(ciSend(e, http.MethodDelete, members+"/"+apitest.Plain, apitest.Admin, nil), http.StatusConflict, "applicant_is_owner")

	// 改角色、移除：路径上的用户名不分大小写
	changed := apitest.OD(t, e.OK(ciSend(e, http.MethodPatch, members+"/CAROL", apitest.Plain, py.NewOD("role", "maintainer")), 200), "改过角色的成员")
	apitest.Want(t, "改过角色的成员", raWithout(changed, "added_at"),
		py.NewOD("username", "carol", "role", "maintainer", "added_by", apitest.Plain, "is_applicant", false))
	removed := apitest.OD(t, e.OK(ciSend(e, http.MethodDelete, members+"/carol", apitest.Plain, nil), 200), "移除成员的应答")
	ciWantKeys(t, "移除成员的应答", removed, "repo_id", "username")
	apitest.Want(t, "移除成员的应答", removed, py.NewOD("repo_id", rid, "username", "carol"))

	// 审计：加三个人（bob、carol 由 alice，dave 由 admin）、改一次角色、移除一个
	raWantAudit(t, "repo_member_added", raAudit(e, audit.RepoMemberAdded),
		py.NewOD("actor", apitest.Plain, "payload", py.NewOD("repo_id", rid, "username", "bob", "role", "maintainer")),
		py.NewOD("actor", apitest.Plain, "payload", py.NewOD("repo_id", rid, "username", "carol", "role", "reader")),
		py.NewOD("actor", apitest.Admin, "payload", py.NewOD("repo_id", rid, "username", "dave", "role", "reader")))
	raWantAudit(t, "repo_member_updated", raAudit(e, audit.RepoMemberUpdated),
		py.NewOD("actor", apitest.Plain, "payload", py.NewOD("repo_id", rid, "username", "carol", "role", "maintainer", "previous_role", "reader")))
	raWantAudit(t, "repo_member_removed", raAudit(e, audit.RepoMemberRemoved),
		py.NewOD("actor", apitest.Plain, "payload", py.NewOD("repo_id", rid, "username", "carol", "role", "maintainer")))

	// 入参不合规格：422；匿名：401
	for _, bad := range []*py.OD{
		py.NewOD("username", "   ", "role", "reader"),
		py.NewOD("username", "a b", "role", "reader"),
		py.NewOD("username", strings.Repeat("x", 65), "role", "reader"),
		py.NewOD("username", 7, "role", "reader"),
		py.NewOD("username", "erin", "role", "boss"),
		py.NewOD("username", "erin"),
	} {
		e.Fail(add(apitest.Plain, bad), http.StatusUnprocessableEntity, "validation_error")
	}
	e.Fail(ciSend(e, http.MethodPatch, members+"/dave", apitest.Plain, py.NewOD()), http.StatusUnprocessableEntity, "validation_error")
	e.Fail(ciSend(e, http.MethodGet, members, "", nil), http.StatusUnauthorized, "auth_required")
	e.Fail(ciSend(e, http.MethodPost, members, "", py.NewOD("username", "erin", "role", "reader")),
		http.StatusUnauthorized, "auth_required")
}

// TestCIPortal_MembersSeeTheRepositoryAndOthersSeeWhatAMissingOneShows：成员看得到这个仓库，不是成员的人看到的与仓库真的
// 不存在时一字不差——
//   - 不是成员的已登录用户看仓库接入、成员名单：404；把编号换成一个不存在的仓库再请求，两份应答的正文只差那个编号；
//   - 同一个用户看这个仓库的构建列表：与不存在的仓库一样是空列表；
//   - 被加成只读成员之后，上面几条都能看了：仓库接入、构建列表、仓库接入列表里看得到它（只有它）。
func TestCIPortal_MembersSeeTheRepositoryAndOthersSeeWhatAMissingOneShows(t *testing.T) {
	e, _ := newMDEnv(t)
	rid := mdConnected(e, apitest.Plain, "org/team")
	missing := pgtest.NewID(t)
	stranger := ciUser(e, "stranger")
	runs := func(repoID, who string) apitest.Resp {
		return e.Send(http.MethodGet, "/v1/runs?repo_id="+repoID, e.UserHeaders(who), nil, "")
	}

	ciWantHidden(t, "仓库接入", ciSend(e, http.MethodGet, ciBase(rid), stranger, nil),
		ciSend(e, http.MethodGet, ciBase(missing), stranger, nil), rid, missing)
	ciWantHidden(t, "成员名单", ciSend(e, http.MethodGet, ciBase(rid)+"/members", stranger, nil),
		ciSend(e, http.MethodGet, ciBase(missing)+"/members", stranger, nil), rid, missing)
	hidden, reallyMissing := runs(rid, stranger), runs(missing, stranger)
	if hidden.Status != reallyMissing.Status || hidden.Text != reallyMissing.Text {
		t.Fatalf("不是成员的人看到的构建列表应与仓库不存在时一字不差：\n  %d %s\n  %d %s",
			hidden.Status, hidden.Text, reallyMissing.Status, reallyMissing.Text)
	}
	// 仓库接入列表里也没有它
	listed := apitest.OD(t, e.OK(e.Send(http.MethodGet, "/v1/repo-access", e.UserHeaders(stranger), nil, ""), 200), "仓库接入列表")
	apitest.Want(t, "陌生人的仓库接入列表", raPick(raItems(t, listed), "full_name"), []any{})

	// 加成只读成员之后
	ciAddMember(e, rid, "stranger", "reader")
	access := apitest.OD(t, e.OK(ciSend(e, http.MethodGet, ciBase(rid), stranger, nil), 200), "成员看的仓库接入")
	apitest.Want(t, "成员看的仓库接入", apitest.Val(access, "full_name"), "org/team")
	apitest.Want(t, "成员看的构建列表总数", apitest.Val(apitest.OD(t, e.OK(runs(rid, stranger), 200), "构建列表"), "total"), apitest.Num(0))
	listed = apitest.OD(t, e.OK(e.Send(http.MethodGet, "/v1/repo-access", e.UserHeaders(stranger), nil, ""), 200), "仓库接入列表")
	apitest.Want(t, "成员的仓库接入列表", raPick(raItems(t, listed), "full_name"), []any{"org/team"})
}

// ─────────────────────────────────────────────────────────────
// D4 GET /v1/me
// ─────────────────────────────────────────────────────────────

// TestCIPortal_MeListsMyRepositoriesAndPermissions：GET /v1/me 告诉门户我是谁、在哪些仓库里是什么角色、有哪些权限：
// 申请人（负责人）五项权限都有；既是自己仓库的负责人、又是别的仓库的维护者的人列出两个仓库（按名字
// 排序，各自的角色与权限）；平台管理员、审批人各自的标志位正确；没有任何仓库的普通用户、管理员、审批人的仓库清单是
// 空的；匿名 401。
func TestCIPortal_MeListsMyRepositoriesAndPermissions(t *testing.T) {
	e, _ := newMDEnv(t)
	team := mdConnected(e, apitest.Plain, "org/team")
	own := mdConnected(e, mdBob, "org/bob")
	ciAddMember(e, team, mdBob, "maintainer")
	me := func(who string) []any {
		e.T.Helper()
		data := apitest.OD(t, e.OK(ciSend(e, http.MethodGet, "/v1/me", who, nil), 200), "/v1/me 的应答")
		out := make([]any, 0)
		for _, item := range apitest.List(t, data, "repos") {
			out = append(out, apitest.OD(t, item, "/v1/me 里的仓库"))
		}
		return out
	}
	all := []any{"read", "operate", "secrets", "members", "admin"}
	maintainer := []any{"read", "operate", "secrets"}

	// alice：org/team 的申请人
	data := apitest.OD(t, e.OK(ciSend(e, http.MethodGet, "/v1/me", apitest.Plain, nil), 200), "/v1/me 的应答")
	ciWantKeys(t, "/v1/me", data, "username", "is_platform_admin", "is_approver", "repos")
	apitest.Want(t, "alice 的 /v1/me", raWithout(data, "repos"),
		py.NewOD("username", apitest.Plain, "is_platform_admin", false, "is_approver", false))
	repos := make([]*py.OD, 0)
	for _, item := range apitest.List(t, data, "repos") {
		repos = append(repos, apitest.OD(t, item, "/v1/me 里的仓库"))
	}
	if len(repos) != 1 {
		t.Fatalf("alice 应当只在 1 个仓库里，实际 %d 个：%s", len(repos), py.Repr(data))
	}
	ciWantKeys(t, "/v1/me 里的一项", repos[0], "repo_id", "provider", "full_name", "role", "permissions")
	apitest.Want(t, "alice 在 org/team", repos[0],
		py.NewOD("repo_id", team, "provider", "atomgit", "full_name", "org/team", "role", "owner", "permissions", all))

	// bob：两个仓库，按名字排序
	apitest.Want(t, "bob 的 /v1/me", me(mdBob), []any{
		py.NewOD("repo_id", own, "provider", "atomgit", "full_name", "org/bob", "role", "owner", "permissions", all),
		py.NewOD("repo_id", team, "provider", "atomgit", "full_name", "org/team", "role", "maintainer", "permissions", maintainer),
	})
	// 只读成员：只有 read
	ciAddMember(e, team, mdCarol, "reader")
	apitest.Want(t, "carol 的 /v1/me", me(mdCarol), []any{
		py.NewOD("repo_id", team, "provider", "atomgit", "full_name", "org/team", "role", "reader", "permissions", []any{"read"}),
	})
	// 管理员、审批人、没有任何仓库的普通用户
	for _, c := range []struct {
		who             string
		admin, approver bool
	}{
		{apitest.Admin, true, false}, {apitest.Approver, false, true}, {ciUser(e, "nobody"), false, false},
	} {
		data = apitest.OD(t, e.OK(ciSend(e, http.MethodGet, "/v1/me", c.who, nil), 200), "/v1/me 的应答")
		apitest.Want(t, c.who+" 的 /v1/me", data,
			py.NewOD("username", c.who, "is_platform_admin", c.admin, "is_approver", c.approver, "repos", []any{}))
	}
	e.Fail(ciSend(e, http.MethodGet, "/v1/me", "", nil), http.StatusUnauthorized, "auth_required")
}

// ─────────────────────────────────────────────────────────────
// D8 authz_denied 审计
// ─────────────────────────────────────────────────────────────

// TestCIPortal_AuthzDenialsAreAudited：已登录的用户被可见范围或角色拒绝时，记一条 authz_denied（谁、哪条路由——路径模板
// 与方法、为什么——不是成员 / 角色不够、涉及哪个仓库、需要哪项权限、应答的状态码）；其余情况都不记——仓库真的不存在、
// 匿名请求（身份依赖那一层就挡回）、身份依赖那一层的 403、成功的请求。
func TestCIPortal_AuthzDenialsAreAudited(t *testing.T) {
	e, _ := newMDEnv(t)
	rid := mdConnected(e, apitest.Plain, "org/team")
	ciAddMember(e, rid, mdBob, "maintainer")
	members := ciBase(rid) + "/members"
	missing := pgtest.NewID(t)
	stranger := ciUser(e, "stranger")

	// 角色不够：维护者想加成员
	ciWantRole(e, ciSend(e, http.MethodPost, members, mdBob, py.NewOD("username", "carol", "role", "reader")), "members")
	// 不是成员：陌生人看名单
	e.Fail(ciSend(e, http.MethodGet, members, stranger, nil), http.StatusNotFound, "not_found")
	raWantAudit(t, "authz_denied", raAudit(e, audit.AuthzDenied),
		py.NewOD("actor", mdBob, "payload", py.NewOD("route", "/v1/repo-access/{repo_id}/members", "method", "POST",
			"reason", "role", "status", apitest.Num(403), "repo_id", rid, "required_permission", "members")),
		py.NewOD("actor", stranger, "payload", py.NewOD("route", "/v1/repo-access/{repo_id}/members", "method", "GET",
			"reason", "hidden", "status", apitest.Num(404), "repo_id", rid)),
	)

	// 以下都不记
	e.Fail(ciSend(e, http.MethodGet, ciBase(missing)+"/members", stranger, nil), http.StatusNotFound, "not_found")
	e.Fail(ciSend(e, http.MethodGet, members, "", nil), http.StatusUnauthorized, "auth_required")
	e.Fail(ciSend(e, http.MethodGet, "/v1/worker-groups", apitest.Plain, nil), http.StatusForbidden, "forbidden")
	e.OK(ciSend(e, http.MethodGet, members, apitest.Plain, nil), 200)
	e.OK(ciSend(e, http.MethodGet, members, mdBob, nil), 200)
	if got := len(raAudit(e, audit.AuthzDenied)); got != 2 {
		t.Fatalf("authz_denied 审计应当只有 2 条，实际 %d 条：%s", got, py.Repr(raAudit(e, audit.AuthzDenied)))
	}
}

// ─────────────────────────────────────────────────────────────
// D5 对外展示
// ─────────────────────────────────────────────────────────────

// TestCIPortal_VisibilityFollowsThePlatformAndApprovalIdentifies：对外展示的几条接口（D5）——
//   - 批准接入那一刻控制面问接入层这个仓库是不是公开的：公开的仓库从批准起对外展示，私有的不展示；识别的时间记在仓库上；
//   - 负责人能关能开；维护者只能看，改设置、重新识别都是 403（需要 admin）；
//   - 平台上不是公开的不能设成对外展示：负责人、管理员都是 409 repository_not_public；
//   - 重新识别：接入层说它变成私有的 → 对外展示随之关闭，匿名目录里不再有它；变回公开不自动打开；接入层连不上时
//     照常回 502；
//   - 识别失败不影响批准：接入层连不上时批准照常成功，仓库记成「还不知道」、不展示；之后识别出来是公开的，补上展示；
//   - 对外展示的每一次变化记一条 repo_visibility_updated 审计。
func TestCIPortal_VisibilityFollowsThePlatformAndApprovalIdentifies(t *testing.T) {
	e, fake := newMDEnv(t)
	fake.visibility["org/open"] = "public"
	fake.visibility["org/closed"] = "private"
	visibility := func(repoID string) string { return ciBase(repoID) + "/visibility" }
	set := func(repoID string, on bool, who string) apitest.Resp {
		return ciSend(e, http.MethodPut, visibility(repoID), who, py.NewOD("public_listing", on))
	}
	facts := func(what string, r apitest.Resp) *py.OD {
		e.T.Helper()
		data := apitest.OD(t, e.OK(r, 200), what)
		ciWantKeys(t, what, data, "repo_id", "platform_public", "public_listing", "visibility_checked_at")
		return data
	}
	down := mdOutage(mdConnectError)

	// 批准接入那一刻的识别
	open := mdConnected(e, apitest.Plain, "org/open")
	apitest.Want(t, "公开仓库", raWithout(facts("公开仓库", ciSend(e, http.MethodGet, visibility(open), apitest.Plain, nil)), "visibility_checked_at"),
		py.NewOD("repo_id", open, "platform_public", true, "public_listing", true))
	if apitest.Str(apitest.OD(t, e.OK(ciSend(e, http.MethodGet, visibility(open), apitest.Plain, nil), 200), "公开仓库"), "visibility_checked_at") == "" {
		t.Error("对外展示设置里应当带上识别的时间")
	}
	closed := mdConnected(e, mdBob, "org/closed")
	apitest.Want(t, "私有仓库", raWithout(facts("私有仓库", ciSend(e, http.MethodGet, visibility(closed), mdBob, nil)), "visibility_checked_at"),
		py.NewOD("repo_id", closed, "platform_public", false, "public_listing", false))
	apitest.Want(t, "匿名看到的公开仓库目录", ciPublicNames(e), []any{"org/open"})

	// 维护者只能看；负责人能关能开
	ciAddMember(e, open, mdBob, "maintainer")
	ciWantRole(e, set(open, false, mdBob), "admin")
	ciWantRole(e, ciSend(e, http.MethodPost, visibility(open)+"/refresh", mdBob, nil), "admin")
	e.OK(ciSend(e, http.MethodGet, visibility(open), mdBob, nil), 200)
	apitest.Want(t, "负责人关掉之后", apitest.Val(facts("关掉", set(open, false, apitest.Plain)), "public_listing"), false)
	apitest.Want(t, "关掉之后的匿名目录", ciPublicNames(e), []any{})
	e.OK(set(open, true, apitest.Plain), 200)

	// 平台上不是公开的不能展示：负责人、管理员都一样
	e.Fail(set(closed, true, mdBob), http.StatusConflict, "repository_not_public")
	e.Fail(set(closed, true, apitest.Admin), http.StatusConflict, "repository_not_public")

	// 重新识别：变成私有 → 对外展示随之关闭
	fake.visibility["org/open"] = "private"
	before := ciIngressAsks(fake)
	apitest.Want(t, "重新识别成私有", raWithout(facts("重新识别", ciSend(e, http.MethodPost, visibility(open)+"/refresh", apitest.Plain, nil)),
		"visibility_checked_at"), py.NewOD("repo_id", open, "platform_public", false, "public_listing", false))
	if asked := ciIngressAsks(fake) - before; asked != 1 {
		t.Fatalf("重新识别应当向接入层问一次，实际 %d 次", asked)
	}
	for _, call := range fake.calls[len(fake.calls)-1:] {
		apitest.Want(t, "问接入层的请求", call.body, py.NewOD("repo", "org/open", "provider", "atomgit"))
	}
	apitest.Want(t, "变成私有之后的匿名目录", ciPublicNames(e), []any{})
	e.Fail(set(open, true, apitest.Plain), http.StatusConflict, "repository_not_public")
	// 接入层连不上：照常回 502，设置不动
	fake.outage = down
	e.Fail(ciSend(e, http.MethodPost, visibility(open)+"/refresh", apitest.Plain, nil), http.StatusBadGateway, "ingress_unreachable")
	fake.outage = nil
	apitest.Want(t, "接入层连不上之后的设置", apitest.Val(facts("设置", ciSend(e, http.MethodGet, visibility(open), apitest.Plain, nil)), "public_listing"), false)
	// 变回公开：不自动打开，负责人再打开
	fake.visibility["org/open"] = "public"
	apitest.Want(t, "重新识别成公开", raWithout(facts("重新识别", ciSend(e, http.MethodPost, visibility(open)+"/refresh", apitest.Plain, nil)),
		"visibility_checked_at"), py.NewOD("repo_id", open, "platform_public", true, "public_listing", false))
	e.OK(set(open, true, apitest.Admin), 200) // 管理员两个方向都能设

	// 识别失败不影响批准：接入层连不上时批准照常成功
	fake.outage = down
	unknown := mdConnected(e, mdCarol, "org/unknown")
	fake.outage = nil
	apitest.Want(t, "识别失败时批准的仓库", raWithout(facts("识别失败", ciSend(e, http.MethodGet, visibility(unknown), mdCarol, nil)),
		"visibility_checked_at"), py.NewOD("repo_id", unknown, "platform_public", nil, "public_listing", false))
	apitest.Want(t, "识别失败的仓库不在匿名目录里", ciPublicNames(e), []any{"org/open"})
	// 之后识别出来是公开的：补上展示
	fake.visibility["org/unknown"] = "public"
	apitest.Want(t, "事后识别", raWithout(facts("事后识别", ciSend(e, http.MethodPost, visibility(unknown)+"/refresh", mdCarol, nil)),
		"visibility_checked_at"), py.NewOD("repo_id", unknown, "platform_public", true, "public_listing", true))
	apitest.Want(t, "补上之后的匿名目录", ciPublicNames(e), []any{"org/open", "org/unknown"})

	// 审计：私有仓库批准那一刻（平台上是不是公开：不知道 → 私有）也记一条，所以一共 8 条——谁、之后展不展示
	rows := raAudit(e, audit.RepoVisibilityUpdated)
	actors := make([]any, 0, len(rows))
	listed := make([]any, 0, len(rows))
	for _, row := range rows {
		actors = append(actors, apitest.Val(row, "actor"))
		listed = append(listed, apitest.Val(apitest.OD(t, apitest.Val(row, "payload"), "审计载荷"), "public_listing"))
	}
	apitest.Want(t, "repo_visibility_updated 的操作者", actors,
		[]any{apitest.Admin, apitest.Admin, apitest.Plain, apitest.Plain, apitest.Plain, apitest.Plain, apitest.Admin, mdCarol})
	apitest.Want(t, "repo_visibility_updated 的展示状态", listed, []any{true, false, false, true, false, false, true, true})
}

// ─────────────────────────────────────────────────────────────
// D6 匿名只读
// ─────────────────────────────────────────────────────────────

// TestCIPortal_AnonymousPublicRoutesShowOnlyListedRepositories：四条匿名只读接口（D6）——
//   - 不带任何身份就能看对外展示的仓库目录（带最近一次构建的状态、时间与构建次数）、它的构建列表、
//     构建详情（作业清单在详情的 jobs 里一起返回，不单独开作业列表的接口）、作业日志；后三条的应答与仓库负责人经登录
//     接口看到的逐字相同（形状相同、记录相同）；
//   - 目录与构建列表支持 limit / offset；不合法的取值 422；
//   - 不对外展示的仓库（平台上是私有的）：四条接口都是 404，文案与仓库 / 构建真的不存在时一字不差；编号写法不对也是 404；
//   - 负责人关掉对外展示之后，刚才还能看的立即变成 404，目录里也没有了；
//   - 匿名取日志的上限比登录后的小：limit / tail 超过 200 行 → 422。
func TestCIPortal_AnonymousPublicRoutesShowOnlyListedRepositories(t *testing.T) {
	e, fake := newMDEnv(t)
	fake.visibility["org/open"] = "public"
	fake.addRepo("org/open", map[string]string{mdRelease: mdManual})
	fake.visibility["org/secret"] = "private"
	fake.addRepo("org/secret", map[string]string{mdRelease: mdManual})
	open := mdConnected(e, apitest.Plain, "org/open")
	secret := mdConnected(e, mdBob, "org/secret")
	missing := pgtest.NewID(t)
	anonymous := func(path string) apitest.Resp { return e.Send(http.MethodGet, path, nil, nil, "") }
	alice := func(path string) apitest.Resp {
		return e.Send(http.MethodGet, path, e.UserHeaders(apitest.Plain), nil, "")
	}
	inputs := py.NewOD("inputs", mdReleaseInputs())
	first := mdDispatchFirst(e, open, apitest.Plain, inputs)
	runID := apitest.Str(first, "run_id")
	secretRun := apitest.Str(mdDispatchFirst(e, secret, mdBob, inputs), "run_id")
	missingRun := pgtest.NewID(t)

	// 目录
	listed := apitest.OD(t, e.OK(anonymous("/v1/public/repos"), 200), "公开仓库目录")
	ciWantKeys(t, "公开仓库目录", listed, "items", "total")
	apitest.Want(t, "公开仓库目录", raWithout(listed, "items"), py.NewOD("total", apitest.Num(1)))
	items := raItems(t, listed)
	ciWantKeys(t, "目录里的一项", items[0], "repo_id", "provider", "full_name", "last_run_status", "last_run_conclusion",
		"last_run_created_at", "run_count")
	apitest.Want(t, "目录里的一项", raWithout(items[0], "last_run_created_at", "last_run_status", "last_run_conclusion"),
		py.NewOD("repo_id", open, "provider", "atomgit", "full_name", "org/open", "run_count", apitest.Num(1)))
	// 最近一次构建的状态与构建详情里的一致（刚触发的构建在排队）
	runDetail := apitest.OD(t, e.OK(anonymous("/v1/public/runs/"+runID), 200), "匿名的构建详情")
	apitest.Want(t, "目录里最近一次构建的状态", apitest.Val(items[0], "last_run_status"), apitest.Val(runDetail, "status"))
	apitest.Want(t, "目录里最近一次构建的状态", apitest.Val(items[0], "last_run_status"), "queued")
	raParse(t, apitest.Str(items[0], "last_run_created_at"))
	paged := apitest.OD(t, e.OK(anonymous("/v1/public/repos?limit=1&offset=1"), 200), "第二页的目录")
	apitest.Want(t, "第二页的目录", paged, py.NewOD("items", []any{}, "total", apitest.Num(1)))
	for _, query := range []string{"limit=0", "limit=201", "offset=-1", "limit=x"} {
		e.Fail(anonymous("/v1/public/repos?"+query), http.StatusUnprocessableEntity, "validation_error")
	}

	// 构建列表：与负责人经登录接口看到的相同
	runs := apitest.OD(t, e.OK(anonymous("/v1/public/repos/"+open+"/runs"), 200), "匿名的构建列表")
	ciWantKeys(t, "匿名的构建列表", runs, "items", "total", "limit", "offset")
	apitest.Want(t, "匿名的构建列表", runs, apitest.OD(t, e.OK(alice("/v1/runs?repo_id="+open), 200), "登录后的构建列表"))
	apitest.Want(t, "按状态筛选", apitest.Val(apitest.OD(t, e.OK(anonymous("/v1/public/repos/"+open+"/runs?status=completed"), 200), "筛选"), "total"), apitest.Num(0))
	e.Fail(anonymous("/v1/public/repos/"+open+"/runs?status=bogus"), http.StatusUnprocessableEntity, "validation_error")
	e.Fail(anonymous("/v1/public/repos/"+open+"/runs?limit=201"), http.StatusUnprocessableEntity, "validation_error")

	// 详情、日志：作业清单随详情的 jobs 一起返回，与登录后的作业列表逐条相同——只是匿名的每一项不带 outputs
	detail := apitest.OD(t, e.OK(anonymous("/v1/public/runs/"+runID), 200), "匿名的构建详情")
	apitest.Want(t, "匿名的构建详情（作业清单之外）", raWithout(detail, "jobs"),
		raWithout(apitest.OD(t, e.OK(alice("/v1/runs/"+runID), 200), "登录后的构建详情"), "jobs"))
	loginJobs := apitest.OD(t, e.OK(alice("/v1/runs/"+runID+"/jobs"), 200), "登录后的作业列表")
	ciWantKeys(t, "登录后的作业列表", loginJobs, "items")
	wantJobs := make([]any, 0)
	for _, item := range apitest.List(t, loginJobs, "items") {
		wantJobs = append(wantJobs, raWithout(apitest.OD(t, item, "登录后的作业"), "outputs"))
	}
	apitest.Want(t, "匿名的构建详情里的作业清单（不带 outputs）", apitest.Val(detail, "jobs"), wantJobs)
	// 作业清单不单独开匿名接口：那条路径不登记，应答与对不上路由的 404 同形
	if r := anonymous("/v1/public/runs/" + runID + "/jobs"); r.Status != http.StatusNotFound || !strings.Contains(r.Text, api.DetailNotFound) {
		t.Fatalf("匿名取作业列表的路径不应当存在：得到 %d %q", r.Status, r.Text)
	}
	jobID := ""
	if jobs := apitest.List(t, detail, "jobs"); len(jobs) > 0 {
		jobID = apitest.Str(apitest.OD(t, jobs[0], "jobs[0]"), "job_id")
	} else {
		t.Fatalf("刚触发的构建应当带着作业：%s", py.Repr(detail))
	}
	// 日志：作业还没真正跑过，日志不会自己出现——两条都是 404 log_not_found。放一份 300 行的日志之后，匿名不带参数拿到
	// 最后 200 行（上限），登录的不带参数拿到全部 300 行（上限 2000）；同一组分段参数两边的结果相同
	publicLogPath := "/v1/public/runs/" + runID + "/jobs/" + jobID + "/log"
	loginLogPath := "/v1/runs/" + runID + "/jobs/" + jobID + "/log"
	e.Fail(anonymous(publicLogPath), http.StatusNotFound, "log_not_found")
	var taskID string
	pgtest.Check(e.T, control.InTx(e.Ctx, e.DB.Pool, func(tx pgx.Tx) error {
		var err error
		taskID, err = ciOf(e).Runs.JobLogTask(e.Ctx, tx, runID, jobID, nil)
		return err
	}))
	store, err := storage.NewArtifactStore(e.Svc.ArtifactDir)
	if err != nil {
		t.Fatal(err)
	}
	lines := make([]string, 0, 300)
	for i := 1; i <= 300; i++ {
		lines = append(lines, "line "+strconv.Itoa(i)+"\n")
	}
	if _, err := store.PutJobLog(taskID, [][]byte{[]byte(strings.Join(lines, ""))}, nil); err != nil {
		t.Fatalf("摆日志：%v", err)
	}
	publicLog, loginLog := anonymous(publicLogPath), alice(loginLogPath)
	apitest.Want(t, "匿名的作业日志的状态", publicLog.Status, http.StatusOK)
	apitest.Want(t, "匿名的作业日志的正文（最后 200 行）", publicLog.Text, strings.Join(lines[100:], ""))
	apitest.Want(t, "匿名返回的行数", publicLog.Header.Get("X-Ohpcd-Log-Returned"), "200")
	apitest.Want(t, "登录后的作业日志的正文（全部）", loginLog.Text, strings.Join(lines, ""))
	apitest.Want(t, "登录后的作业日志的行数", loginLog.Header.Get("X-Ohpcd-Log-Total-Lines"), "300")
	apitest.Want(t, "同样要最后 20 行，两边相同", anonymous(publicLogPath+"?tail=20").Text, alice(loginLogPath+"?tail=20").Text)
	// 日志是流式应答、不是信封：只看状态码与行数头。登录后要 300 行拿得到（上限 2000），匿名要 201 行回 422
	if r := alice(loginLogPath + "?limit=300"); r.Status != http.StatusOK || r.Header.Get("X-Ohpcd-Log-Returned") != "300" {
		t.Fatalf("登录后要 300 行日志：得到 %d %s（返回 %s 行）", r.Status, r.Text, r.Header.Get("X-Ohpcd-Log-Returned"))
	}
	for _, query := range []string{"?limit=201", "?tail=201", "?tail=x"} {
		e.Fail(anonymous(publicLogPath+query), http.StatusUnprocessableEntity, "validation_error")
	}
	// 要 0 行是合法的（与登录后相同）：200、空正文
	if r := anonymous(publicLogPath + "?limit=0"); r.Status != http.StatusOK || r.Text != "" || r.Header.Get("X-Ohpcd-Log-Returned") != "0" {
		t.Fatalf("匿名要 0 行日志：得到 %d %q（返回 %s 行）", r.Status, r.Text, r.Header.Get("X-Ohpcd-Log-Returned"))
	}

	// 不对外展示的仓库：四条都是 404，与不存在时一字不差（作业清单没有单独的接口，随详情走）
	ciWantHidden(t, "私有仓库的构建列表", anonymous("/v1/public/repos/"+secret+"/runs"),
		anonymous("/v1/public/repos/"+missing+"/runs"), secret, missing)
	ciWantHidden(t, "私有仓库的构建详情", anonymous("/v1/public/runs/"+secretRun), anonymous("/v1/public/runs/"+missingRun), secretRun, missingRun)
	e.Fail(anonymous("/v1/public/runs/"+secretRun+"/jobs/"+jobID+"/log"), http.StatusNotFound, "not_found")
	e.Fail(anonymous("/v1/public/runs/not-a-uuid"), http.StatusNotFound, "not_found")
	e.Fail(anonymous("/v1/public/repos/not-a-uuid/runs"), http.StatusNotFound, "not_found")
	e.Fail(anonymous("/v1/public/runs/not-a-uuid/jobs/not-a-uuid/log"), http.StatusNotFound, "not_found")
	// 私有仓库的构建也不在匿名的目录里（上面已断言目录只有 org/open）

	// 负责人关掉对外展示：立即 404
	e.OK(ciSend(e, http.MethodPut, ciBase(open)+"/visibility", apitest.Plain, py.NewOD("public_listing", false)), 200)
	for _, path := range []string{
		"/v1/public/repos/" + open + "/runs", "/v1/public/runs/" + runID,
		"/v1/public/runs/" + runID + "/jobs/" + jobID + "/log",
	} {
		e.Fail(anonymous(path), http.StatusNotFound, "not_found")
	}
	apitest.Want(t, "关掉之后的匿名目录", ciPublicNames(e), []any{})
}

// ─────────────────────────────────────────────────────────────
// D3 / D7 成员能做什么
// ─────────────────────────────────────────────────────────────

// TestCIPortal_MaintainerOperatesAndReaderOnlyReads：角色在既有接口上的体现（D3）与负责人签发的登记票据、本仓库的工位
// 与接入进度（D7）——
//   - 维护者能手动触发、取消、重新运行、停用工作流、写仓库密钥；只读成员这些是 403（error 对象里带着需要的权限），
//     但能看构建列表、详情、作业；维护者不能续期（需要 admin）；
//   - 与仓库无关的已登录用户触发：404，与仓库不存在时一字不差；
//   - 没有可用的工位组时负责人签不出登记票据（409 no_usable_worker_group）；有了之后签出的一次性票据应答的形状与
//     管理员那条相同（max_uses 是 1），审计记在 ticket.created 里、带仓库编号；维护者签不了（需要 admin）；
//   - 工位清单与接入进度：只读成员也能看，工位清单里没有主机名、租户、隔离级别。
func TestCIPortal_MaintainerOperatesAndReaderOnlyReads(t *testing.T) {
	e, fake := newMDEnv(t)
	fake.addRepo("org/team", map[string]string{mdRelease: mdManual})
	rid := mdConnected(e, apitest.Plain, "org/team")
	ciAddMember(e, rid, mdBob, "maintainer")
	ciAddMember(e, rid, mdCarol, "reader")
	stranger := ciUser(e, "stranger")
	missing := pgtest.NewID(t)
	inputs := py.NewOD("inputs", mdReleaseInputs())
	post := func(path, who string) apitest.Resp { return ciSend(e, http.MethodPost, path, who, nil) }

	// 触发
	first := mdDispatchFirst(e, rid, mdBob, inputs)
	runID := apitest.Str(first, "run_id")
	ciWantRole(e, mdDispatch(e, rid, mdCarol, inputs), "operate")
	ciWantHidden(t, "陌生人触发", mdDispatch(e, rid, stranger, inputs), mdDispatch(e, missing, stranger, inputs), rid, missing)
	// 读
	for _, who := range []string{mdBob, mdCarol} {
		e.OK(e.Send(http.MethodGet, "/v1/runs/"+runID, e.UserHeaders(who), nil, ""), 200)
		e.OK(e.Send(http.MethodGet, "/v1/runs/"+runID+"/jobs", e.UserHeaders(who), nil, ""), 200)
		if names := raPick(raItems(t, mdRunList(e, who)), "run_id"); len(names) != 1 || names[0] != runID {
			t.Fatalf("%s 的构建列表应当只有这一条构建，实际 %v", who, names)
		}
	}
	// 取消、重新运行、工作流启停、仓库密钥：维护者可以，只读成员 403
	e.OK(post("/v1/runs/"+runID+"/cancel", mdBob), 200)
	ciWantRole(e, mdRerun(e, runID, mdCarol), "operate")
	e.OK(mdSetState(e, rid, mdRelease, mdOff, mdBob), 200)
	ciWantRole(e, mdSetState(e, rid, mdRelease, mdOn, mdCarol), "operate")
	e.OK(mdSetState(e, rid, mdRelease, mdOn, mdBob), 200)
	e.OK(ciSend(e, http.MethodPut, ciBase(rid)+"/secrets/TEST_TOKEN", mdBob, py.NewOD("value", "value-not-a-real-secret")), 200)
	ciWantRole(e, ciSend(e, http.MethodPut, ciBase(rid)+"/secrets/ANOTHER", mdCarol, py.NewOD("value", "value-not-a-real-secret")),
		"secrets")
	ciWantRole(e, ciSend(e, http.MethodGet, ciBase(rid)+"/secrets", mdCarol, nil), "secrets")
	e.OK(ciSend(e, http.MethodGet, ciBase(rid)+"/secrets", mdBob, nil), 200)
	// 续期：只有负责人与管理员
	ciWantRole(e, ciSend(e, http.MethodPost, ciBase(rid)+"/renew", mdCarol, py.NewOD("term_days", apitest.Num(30))), "admin")

	// 登记票据：租户的默认组只对选定的仓库开放、又没选这个仓库时，本仓库没有可用的工位组
	tickets := ciBase(rid) + "/join-tickets"
	e.DB.ExecSQL("UPDATE worker_groups SET visibility = 'selected' WHERE tenant_id = CAST($1 AS uuid)", apitest.DefaultTenant)
	e.Fail(ciSend(e, http.MethodPost, tickets, apitest.Plain, py.NewOD()), http.StatusConflict, "no_usable_worker_group")
	e.DB.ExecSQL("UPDATE worker_groups SET visibility = 'all' WHERE tenant_id = CAST($1 AS uuid)", apitest.DefaultTenant)
	mdWorker(e, "w-host-a")
	ciWantRole(e, ciSend(e, http.MethodPost, tickets, mdBob, py.NewOD()), "admin")
	ticket := apitest.OD(t, e.OK(ciSend(e, http.MethodPost, tickets, apitest.Plain, py.NewOD()), 200), "负责人签发的登记票据")
	ciWantKeys(t, "负责人签发的登记票据", ticket, "ticket_id", "tenant_id", "secret", "max_uses", "expires_at", "worker_group_id")
	apitest.Want(t, "票据只能用一次", apitest.Val(ticket, "max_uses"), apitest.Num(1))
	adminTicket := apitest.OD(t, e.OK(ciSend(e, http.MethodPost, "/v1/runners/join-tickets", apitest.Admin, py.NewOD()), 200), "管理员签发的登记票据")
	apitest.Want(t, "与管理员那条的键相同", ticket.Keys, adminTicket.Keys)
	// 审计不另起事件：负责人签的那一张记在已有的 ticket.created 里，载荷里多一项 repo_id；管理员签的那一张没有这一项。
	// 按操作者分开数（夹具登记工位的那一张是夹具自己的操作者 accVerifierID 签的）
	byActor := map[string][]*py.OD{}
	for _, row := range raAudit(e, audit.TicketCreated) {
		byActor[apitest.Str(row, "actor")] = append(byActor[apitest.Str(row, "actor")], row)
	}
	if len(byActor[apitest.Plain]) != 1 || len(byActor[apitest.Admin]) != 1 || len(byActor[accVerifierID]) != 1 || len(byActor) != 3 {
		t.Fatalf("ticket.created 审计：负责人 1 张、管理员 1 张、夹具 1 张，实际 %d 个操作者 %s", len(byActor), py.Repr(byActor))
	}
	apitest.Want(t, "负责人签发的票据的审计里记着仓库", apitest.Val(apitest.OD(t, apitest.Val(byActor[apitest.Plain][0], "payload"), "审计载荷"), "repo_id"), rid)
	apitest.Want(t, "管理员签发的票据的审计里不记仓库", apitest.OD(t, apitest.Val(byActor[apitest.Admin][0], "payload"), "审计载荷").Vals["repo_id"], nil)
	apitest.Want(t, "管理员签发的票据的审计里记着主机名限定", apitest.Val(apitest.OD(t, apitest.Val(byActor[apitest.Admin][0], "payload"), "审计载荷"), "hostname"), nil)

	// 工位清单、接入进度：只读成员也能看；清单里没有主机名、租户、隔离级别
	for _, who := range []string{apitest.Plain, mdBob, mdCarol} {
		workers := apitest.OD(t, e.OK(ciSend(e, http.MethodGet, ciBase(rid)+"/workers", who, nil), 200), "工位清单")
		ciWantKeys(t, "工位清单", workers, "items", "total")
		list := raItems(t, workers)
		if len(list) != 1 {
			t.Fatalf("工位清单应有 1 台（夹具登记的那一台），实际 %d 台", len(list))
		}
		// 清单里每一项都带着登记人与清理状态：
		// 门户据此标出哪些工位是负责人自己登记的、哪些清理未完成
		ciWantKeys(t, "工位清单里的一项", list[0], "worker_id", "worker_group_id", "worker_group_name", "online", "os",
			"capabilities", "version", "last_heartbeat_at", "registered_by", "cleaning")
		apitest.Want(t, "夹具的工位还没开始清理", apitest.Val(list[0], "cleaning"), false)
		if apitest.Val(list[0], "registered_by") == nil {
			t.Fatal("夹具登记的工位应带着登记人（签发登记票据的那个人）")
		}
		setup := apitest.OD(t, e.OK(ciSend(e, http.MethodGet, ciBase(rid)+"/setup", who, nil), 200), "接入进度")
		ciWantKeys(t, "接入进度", setup, "repo_id", "webhook_base_url", "has_webhook_key", "workflow_count", "has_online_worker",
			"run_count", "worker_groups", "isolation")
		apitest.Want(t, "接入进度", raWithout(setup, "webhook_base_url", "has_online_worker", "worker_groups", "isolation"),
			py.NewOD("repo_id", rid, "has_webhook_key", false, "workflow_count", apitest.Num(1), "run_count", apitest.Num(1)))
		// 隔离级别的核对只有汇总的个数：仓库的最低隔离级别（没有改过，是缺省的 strong）与够得上的在线工位数，
		// 不带任何一台工位的隔离级别
		isolation := apitest.OD(t, apitest.Val(setup, "isolation"), "接入进度里的隔离级别核对")
		// can_change：这个人能不能改仓库的最低隔离级别（申请人能，维护者与只读成员不能）；lowerable：现在真降得下去的
		// 级别，还没有能接降级任务的工位，所以是空的
		ciWantKeys(t, "隔离级别核对", isolation, "required", "online_workers", "capable_workers", "can_change", "lowerable")
		apitest.Want(t, "仓库的最低隔离级别", isolation.Vals["required"], "strong")
		apitest.Want(t, "能不能改最低隔离级别（只有负责人能）", isolation.Vals["can_change"], who == apitest.Plain)
		apitest.Want(t, "没有能接降级任务的工位", isolation.Vals["lowerable"], []any{})
		// 夹具的工位是 strong、登记后不一定报过心跳：在线数可能是 0 或 1，够得上的不会多于在线的
		if online, capable := apitest.IntAt(e.T, isolation, "online_workers"), apitest.IntAt(e.T, isolation, "capable_workers"); online < 0 || online > 1 || capable < 0 || capable > online {
			t.Fatalf("隔离级别核对的个数不对：在线 %d、够得上 %d", online, capable)
		}
	}
	ciWantHidden(t, "陌生人看的工位清单", ciSend(e, http.MethodGet, ciBase(rid)+"/workers", stranger, nil),
		ciSend(e, http.MethodGet, ciBase(missing)+"/workers", stranger, nil), rid, missing)
}
