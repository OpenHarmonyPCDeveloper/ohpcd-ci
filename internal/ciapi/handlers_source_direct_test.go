package ciapi

// 源码直连在控制面一侧（不连库；Go 版独有，Runner 协议次版本 1.2）：任务描述里取源码的那几项、要不要直连的判断
// 怎么调用查库的两步、换限时下载地址那条接口的各种应答、/result 里 source 的取值范围、路由登记。
// 真流程（真租约、真审计链、每条任务 20 次的上限、认领应答里带 source）在 source_direct_pgtest_test.go。

import (
	"context"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/credential"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 单测夹具值（都不是真实值）：换来的地址里带一段假的凭据，用来核对它不进审计、不进错误信息。
var (
	sdRepoID    = "5d6e7f80-9131-4522-8334-455667788990"
	sdTicket    = "FAKE-TICKET-VALUE"
	sdTicketURL = "https://codeload.github.com/ohpcd/demo/tar.gz/" + saSHA + "?token=" + sdTicket
	sdExpires   = time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
)

// sdPayload：一条 CI 任务描述（同取源码包那组测试的 saPayload），job.source 里带平台 github。
func sdPayload(event string) *py.OD {
	payload := saPayload(saPayloadOpts{eventName: event})
	job, _ := payload.Get("job")
	source, _ := job.(*py.OD).Get("source")
	source.(*py.OD).Set("provider", "github")
	return payload
}

// sdEnv：处理器 + 记调用的桩。held 是任务描述（nil = 任务不在这个工位手上）；minor 是工位登记的协议次版本；
// groupOn 是工位组的开关；facts 是仓库登记表上的几项（nil = 没登记过）。
type sdEnv struct {
	t          *testing.T
	srv        *api.Server
	h          *handlers
	settings   *control.Settings
	held       *py.OD
	minor      int
	groupOn    bool
	facts      *repos.SourceDirectFacts
	issued     int64 // 这条任务已经签发过几次（不算等锁的那一次数）
	ticket     func(repo, sha, provider string) (*dispatch.SourceTicket, error)
	audits     []audit.Entry
	groupArgs  []string
	factsArgs  []string
	ticketArgs []string
}

func newSD(t *testing.T) *sdEnv {
	t.Helper()
	auth := testAuth(t, nil)
	e := &sdEnv{t: t, settings: auth.Settings, held: sdPayload("push"), minor: 12, groupOn: true,
		facts: &repos.SourceDirectFacts{RepoID: sdRepoID, Provider: "github", Visibility: "private",
			Supported: true, Method: "archive", ArchiveURLPrefix: "https://codeload.github.com/ohpcd/demo/tar.gz/"},
		ticket: func(string, string, string) (*dispatch.SourceTicket, error) {
			return &dispatch.SourceTicket{URL: sdTicketURL, ExpiresAt: sdExpires}, nil
		}}
	svc := &api.Services{Settings: e.settings}
	h := newHandlers(api.NewHandlerBase(svc), &Services{SourceDirect: true})
	e.h = h
	h.sourceTx = func(ctx context.Context, fn func(pgx.Tx) error) error { return fn(nil) }
	h.sourceHeld = func(_ context.Context, _ pgx.Tx, _ lease.Fenced) (*py.OD, error) { return e.held, nil }
	h.sourceDirect = &sourceDirectStubs{
		groupSwitch: func(_ context.Context, _ pgx.Tx, workerID string) (bool, error) {
			e.groupArgs = append(e.groupArgs, workerID)
			return e.groupOn, nil
		},
		repoFacts: func(_ context.Context, _ pgx.Tx, tenantID, provider, fullName string) (*repos.SourceDirectFacts, error) {
			e.factsArgs = append(e.factsArgs, tenantID+"/"+provider+"/"+fullName)
			return e.facts, nil
		},
		ticket: func(_ context.Context, repo, sha, provider string) (*dispatch.SourceTicket, error) {
			e.ticketArgs = append(e.ticketArgs, repo+" "+sha+" "+provider)
			return e.ticket(repo, sha, provider)
		},
		count: func(context.Context, pgx.Tx, string) (int64, error) { return e.issued, nil },
		issued: func(_ context.Context, _ pgx.Tx, taskID string, en audit.Entry) error {
			if taskID != saTask {
				t.Errorf("审计应当记在任务 %s 上，得到 %s", saTask, taskID)
			}
			e.audits = append(e.audits, en)
			return nil
		},
	}
	e.srv = newTestServer(t, auth, svc, h)
	// 工位身份依赖换成固定的那个工位（协议次版本按 minor）
	e.srv.AuthenticateWorker = func(context.Context, *string) (*credential.WorkerIdentity, error) {
		return &credential.WorkerIdentity{WorkerID: saWorker, TenantID: "t", JTI: "jti",
			ExpiresAt: time.Now().Add(time.Hour), ProtocolMinor: e.minor}, nil
	}
	return e
}

// send：以工位的身份调一次换限时下载地址。fencing 为 nil 表示不带 fencing 头。不带请求体。
func (e *sdEnv) send(taskID string, fencing *string) jlResp {
	e.t.Helper()
	path := "/v1/runners/tasks/" + taskID + "/source-ticket"
	req := &http.Request{
		Method: http.MethodPost, URL: &url.URL{Path: path}, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		RequestURI: path, Host: "testserver", Header: make(http.Header), Body: http.NoBody,
	}
	if fencing != nil {
		req.Header.Set("X-Ohpcd-Fencing-Token", *fencing)
	}
	rec := httptest.NewRecorder()
	e.srv.ServeHTTP(rec, req)
	r := jlResp{status: rec.Code, header: rec.Header(), raw: rec.Body.Bytes()}
	if v, err := py.DecodeJSONOrdered(r.raw); err == nil {
		r.body, _ = v.(*py.OD)
	}
	return r
}

// 任务描述里的 job.source 与事件名：只有 CI 作业、且源码可用才有。
func TestSourceJobOf(t *testing.T) {
	job := sourceJobOf("ci.actions", sdPayload("push"))
	if job == nil || job.event != "push" || sourceText(job.source, "repository") != saRepo ||
		sourceText(job.source, "sha") != saSHA || sourceText(job.source, "provider") != "github" {
		t.Fatalf("CI 作业的描述里应当取到 job.source 与事件名，得到 %+v", job)
	}
	for _, c := range []struct {
		what string
		kind string
		body *py.OD
	}{
		{"不是 CI 作业", "ai.task", sdPayload("push")},
		{"没有任务类型", "", sdPayload("push")},
		{"没有任务描述", "ci.actions", nil},
		{"描述不是对象", "ci.actions", py.NewOD("job", "x")},
		{"没有 job.source", "ci.actions", saPayload(saPayloadOpts{noSource: true})},
		{"源码不可用", "ci.actions", saPayload(saPayloadOpts{unavailable: true})},
	} {
		if job := sourceJobOf(c.kind, c.body); job != nil {
			t.Errorf("%s时应当没有可取的源码，得到 %+v", c.what, job)
		}
	}
	// 事件名缺失或不是字符串：有 job.source，事件名按空串算（决策那一步按「认不出的事件类型」处理）
	noEvent := sdPayload("push")
	jobDict, _ := noEvent.Get("job")
	context, _ := jobDict.(*py.OD).Get("context")
	context.(*py.OD).Set("github", py.NewOD("event_name", nil))
	if job := sourceJobOf("ci.actions", noEvent); job == nil || job.event != "" {
		t.Errorf("事件名缺失时事件名应当是空串，得到 %+v", job)
	}
}

// 要不要直连：先做不查库的判断，成立了才查工位组的开关、再查仓库登记表。
func TestSourceDecision(t *testing.T) {
	public := &repos.SourceDirectFacts{RepoID: sdRepoID, Provider: "github", Visibility: "public",
		Supported: true, Method: "archive", ArchiveURLPrefix: "https://codeload.github.com/ohpcd/demo/tar.gz/"}
	private := &repos.SourceDirectFacts{RepoID: sdRepoID, Provider: "github", Visibility: "private",
		Supported: true, Method: "archive", ArchiveURLPrefix: "https://codeload.github.com/ohpcd/demo/tar.gz/"}
	git := &repos.SourceDirectFacts{RepoID: sdRepoID, Provider: "atomgit", Visibility: "public",
		Supported: true, Method: "git", GitURL: "https://atomgit.com/ohpcd/demo.git"}
	for _, c := range []struct {
		what                        string
		on                          bool
		minor                       int
		event                       string
		groupOn                     bool
		facts                       *repos.SourceDirectFacts
		groupCalls, factsCalls      int
		visibility, method, wantURL string
		wantNil                     bool
	}{
		{what: "总开关关着", on: false, groupOn: true, facts: private, wantNil: true},
		{what: "工位讲的是 1.1", on: true, minor: 11, groupOn: true, facts: private, wantNil: true},
		{what: "合并请求触发的任务", on: true, minor: 12, event: "pull_request", groupOn: true, facts: private, wantNil: true},
		{what: "工位组没打开", on: true, minor: 12, groupOn: false, facts: private, groupCalls: 1, wantNil: true},
		{what: "仓库没登记过", on: true, minor: 12, groupOn: true, groupCalls: 1, factsCalls: 1, wantNil: true},
		{what: "仓库的公开 / 私有还不知道", on: true, minor: 12, groupOn: true, groupCalls: 1, factsCalls: 1, wantNil: true,
			facts: &repos.SourceDirectFacts{RepoID: sdRepoID, Provider: "github"}},
		{what: "私有仓库", on: true, minor: 12, groupOn: true, facts: private, groupCalls: 1, factsCalls: 1,
			visibility: "private", method: "archive"},
		{what: "公开仓库", on: true, minor: 12, groupOn: true, facts: public, groupCalls: 1, factsCalls: 1,
			visibility: "public", method: "archive", wantURL: "https://codeload.github.com/ohpcd/demo/tar.gz/" + saSHA},
		{what: "公开仓库、git 取法", on: true, minor: 12, groupOn: true, facts: git, groupCalls: 1, factsCalls: 1,
			visibility: "public", method: "git", wantURL: "https://atomgit.com/ohpcd/demo.git"},
		{what: "讲 1.3 的工位", on: true, minor: 13, groupOn: true, facts: private, groupCalls: 1, factsCalls: 1,
			visibility: "private", method: "archive"},
	} {
		h := newHandlers(api.NewHandlerBase(&api.Services{}), &Services{SourceDirect: c.on})
		groupCalls, factsCalls := 0, 0
		h.sourceDirect = &sourceDirectStubs{
			groupSwitch: func(_ context.Context, _ pgx.Tx, _ string) (bool, error) { groupCalls++; return c.groupOn, nil },
			repoFacts: func(_ context.Context, _ pgx.Tx, tenantID, provider, fullName string) (*repos.SourceDirectFacts, error) {
				factsCalls++
				if tenantID != "tenant-1" || provider != "github" || fullName != saRepo {
					t.Errorf("%s：查仓库时应当带上租户、平台与仓库名，得到 %q %q %q", c.what, tenantID, provider, fullName)
				}
				return c.facts, nil
			},
		}
		event := c.event
		if event == "" {
			event = "push"
		}
		d, facts, err := h.sourceDecision(context.Background(), nil, sourceJobOf("ci.actions", sdPayload(event)),
			&credential.WorkerIdentity{WorkerID: saWorker, TenantID: "tenant-1", ProtocolMinor: c.minor})
		if err != nil {
			t.Fatalf("%s：%v", c.what, err)
		}
		if groupCalls != c.groupCalls || factsCalls != c.factsCalls {
			t.Errorf("%s：查工位组 %d 次、查仓库 %d 次；应为 %d、%d", c.what, groupCalls, factsCalls, c.groupCalls, c.factsCalls)
		}
		if c.wantNil {
			if d != nil || facts != nil {
				t.Errorf("%s：不应直连，得到 %+v", c.what, d)
			}
			continue
		}
		if d == nil {
			t.Fatalf("%s：应当直连", c.what)
		}
		if facts != c.facts || d.Visibility != c.visibility || d.Method != c.method || d.URL != c.wantURL {
			t.Errorf("%s：得到 %+v；应为 %s / %s / 地址 %q", c.what, *d, c.visibility, c.method, c.wantURL)
		}
	}
	// 没有建服务对象的处理器：当作总开关关着
	h := &handlers{}
	if d, _, err := h.sourceDecision(context.Background(), nil, sourceJobOf("ci.actions", sdPayload("push")),
		&credential.WorkerIdentity{ProtocolMinor: 12}); err != nil || d != nil {
		t.Errorf("没有服务对象时不应直连，得到 %+v, %v", d, err)
	}
}

// 换限时下载地址：成功的应答、两种 409、502 / 503、到上限 429；审计与错误信息里都不出现地址。
func TestSourceTicket(t *testing.T) {
	fencing := saStr("7")

	// 成功：地址只出现在应答里；审计只记仓库编号、取法与有效期
	e := newSD(t)
	r := e.send(saTask, fencing)
	if r.status != http.StatusOK || apitest.Val(r.body, "ok") != true {
		t.Fatalf("换地址：%d %s", r.status, r.text())
	}
	data := apitest.OD(t, apitest.Val(r.body, "data"), "data")
	if !apitest.HasKeys(data, "method", "url", "expires_at", "fallback") {
		t.Fatalf("应答的键集不对：%s", r.text())
	}
	if apitest.Str(data, "method") != "archive" || apitest.Str(data, "url") != sdTicketURL ||
		apitest.Str(data, "expires_at") != "2026-12-10T09:00:00Z" || apitest.Str(data, "fallback") != "relay" {
		t.Errorf("应答不对：%s", r.text())
	}
	if want := saRepo + " " + saSHA + " github"; strings.Join(e.ticketArgs, ",") != want {
		t.Errorf("向接入层换地址时应当带上仓库、提交号与平台，得到 %q；应为 %q", e.ticketArgs, want)
	}
	if len(e.audits) != 1 || e.audits[0].Type != cifeature.TaskSourceTicketIssued || e.audits[0].Actor != "worker:"+saWorker {
		t.Fatalf("应当记一条 task.source_ticket_issued：%+v", e.audits)
	}
	if text, err := py.Dumps(e.audits[0].Payload); err != nil || text != `{"repo_id":"`+sdRepoID+`","method":"archive","expires_at":"2026-12-10T09:00:00Z"}` {
		t.Errorf("审计载荷应当只有仓库编号、取法与有效期，得到 %s（%v）", text, err)
	}

	conflict := func(what string, e *sdEnv) {
		t.Helper()
		r := e.send(saTask, fencing)
		jlWantCode(t, what, r, http.StatusConflict, CodeSourceModeConflict)
		if len(e.ticketArgs) != 0 || len(e.audits) != 0 {
			t.Errorf("%s：不该向接入层换地址、不该记审计", what)
		}
	}
	// 任务不在这个工位手上 → 409 fencing_conflict
	e = newSD(t)
	e.held = nil
	r = e.send(saTask, fencing)
	jlWantCode(t, "任务不在手上", r, http.StatusConflict, "fencing_conflict")
	if len(e.ticketArgs) != 0 || len(e.groupArgs) != 0 {
		t.Error("任务不在工位手上时不该再往下查")
	}
	// 请求本身不合规：422
	jlWantCode(t, "任务号不是 UUID", newSD(t).send("not-a-uuid", fencing), http.StatusUnprocessableEntity, domain.CodeValidation)
	jlWantCode(t, "不带 fencing 头", newSD(t).send(saTask, nil), http.StatusUnprocessableEntity, domain.CodeValidation)

	// 这条任务此刻不该直连 → 409 source_mode_conflict
	e = newSD(t)
	e.held = saPayload(saPayloadOpts{typ: "ai.task"})
	conflict("不是 CI 作业", e)
	e = newSD(t)
	e.held = sdPayload("pull_request")
	conflict("合并请求触发的任务", e)
	e = newSD(t)
	e.h.services.SourceDirect = false
	conflict("总开关关着", e)
	e = newSD(t)
	e.groupOn = false
	conflict("工位组没打开", e)
	e = newSD(t)
	e.minor = 11
	conflict("工位讲的是 1.1", e)
	e = newSD(t)
	e.facts = nil
	conflict("仓库没登记过", e)
	e = newSD(t)
	e.facts.Visibility = ""
	conflict("公开 / 私有还不知道", e)
	// 公开仓库：地址已经在认领应答里给了最终的那个，不必换
	e = newSD(t)
	e.facts.Visibility = "public"
	conflict("公开仓库", e)
	e = newSD(t)
	e.facts.Visibility, e.facts.Method, e.facts.GitURL = "public", "git", "https://atomgit.com/ohpcd/demo.git"
	conflict("git 取法", e)

	// 接入层没配置 → 503（错误码照控制面现有的写法）；其余换不到 → 502 upstream_error。接入层的原文不透出
	leak := "接入层原文-不透出-" + sdTicket
	for _, c := range []struct {
		what   string
		status int
		code   string
		answer func(string, string, string) (*dispatch.SourceTicket, error)
	}{
		{"接入层没配置", http.StatusServiceUnavailable, dispatch.CodeIngressNotConfigured,
			func(string, string, string) (*dispatch.SourceTicket, error) {
				return nil, dispatch.IngressNotConfigured(leak)
			}},
		{"接入层连不上", http.StatusBadGateway, CodeUpstreamError,
			func(string, string, string) (*dispatch.SourceTicket, error) {
				return nil, dispatch.IngressUnreachable(leak)
			}},
		{"接入层没给地址", http.StatusBadGateway, CodeUpstreamError,
			func(string, string, string) (*dispatch.SourceTicket, error) { return nil, nil }},
		{"地址不是 https", http.StatusBadGateway, CodeUpstreamError,
			func(string, string, string) (*dispatch.SourceTicket, error) {
				return &dispatch.SourceTicket{URL: "http://codeload.github.com/ohpcd/demo/tar.gz/" + saSHA + "?token=" + sdTicket}, nil
			}},
		{"地址的主机名不在允许名单里", http.StatusBadGateway, CodeUpstreamError,
			func(string, string, string) (*dispatch.SourceTicket, error) {
				return &dispatch.SourceTicket{URL: "https://downloads.example.invalid/x?token=" + sdTicket, ExpiresAt: sdExpires}, nil
			}},
		{"地址里带着用户名口令", http.StatusBadGateway, CodeUpstreamError,
			func(string, string, string) (*dispatch.SourceTicket, error) {
				return &dispatch.SourceTicket{URL: "https://user:" + sdTicket + "@codeload.github.com/x", ExpiresAt: sdExpires}, nil
			}},
	} {
		e := newSD(t)
		e.ticket = c.answer
		r := e.send(saTask, fencing)
		jlWantCode(t, c.what, r, c.status, c.code)
		if strings.Contains(r.text(), leak) || strings.Contains(r.text(), sdTicket) || strings.Contains(r.text(), "example.invalid") {
			t.Errorf("%s：错误信息里不该出现接入层的原文或地址：%s", c.what, r.text())
		}
		if len(e.audits) != 0 {
			t.Errorf("%s：没换到地址不该记「签发」", c.what)
		}
	}

	// 每条任务至多 20 次：已经签发过 20 次的不再去打扰接入层与托管平台
	e = newSD(t)
	e.issued = sourceTicketLimit
	jlWantCode(t, "到上限", e.send(saTask, fencing), http.StatusTooManyRequests, CodeSourceTicketLimit)
	if len(e.ticketArgs) != 0 || len(e.audits) != 0 {
		t.Error("到上限之后不该再向接入层换地址、不该记审计")
	}
	e = newSD(t)
	e.issued = sourceTicketLimit - 1
	if r := e.send(saTask, fencing); r.status != http.StatusOK {
		t.Errorf("还差一次到上限时应当照常换到地址：%d %s", r.status, r.text())
	}
}

// 换限时下载地址那条路由（CI 登记）：任务级接口（认任务级凭据，协议 1.2 起）、鉴权依赖与其余任务级接口相同、没有请求体
// （所以不登记请求体上限——上限只管带请求体参数的路由与说明里点了名的几条）、不进接口文档、不转发门户、处理器登记过。
func TestSourceTicketRouteIsRegisteredLikeTheTaskEndpoints(t *testing.T) {
	svc := &api.Services{}
	h := newHandlers(api.NewHandlerBase(svc), &Services{})
	if err := svc.RegisterFeature(ciFeature(h)); err != nil {
		t.Fatal(err)
	}
	var found *api.Route
	for _, rt := range svc.FeatureRoutes() {
		if rt.Name == "source_ticket" {
			rt := rt
			found = &rt
		}
	}
	if found == nil {
		t.Fatal("路由表里没有 source_ticket")
	}
	rt := found
	if !rt.TaskLevel || rt.MinProtocolMinor != 2 {
		t.Errorf("source_ticket 应当标成任务级接口、协议 1.2 起：TaskLevel %v、MinProtocolMinor %d", rt.TaskLevel, rt.MinProtocolMinor)
	}
	if rt.BodyLimit != api.LimitDefault {
		t.Error("source_ticket 没有请求体，不该登记请求体上限（上限只管带请求体参数的路由与说明里点了名的几条）")
	}
	if rt.Path != "/v1/runners/tasks/{task_id}/source-ticket" || len(rt.Methods) != 1 || rt.Methods[0] != http.MethodPost {
		t.Errorf("source_ticket 是 %v %s", rt.Methods, rt.Path)
	}
	if rt.Body != nil || len(rt.QueryParams)+len(rt.HeaderParams) != 0 || len(rt.PathParams) != 1 {
		t.Errorf("source_ticket 只有路径参数 task_id：body=%v query=%v header=%v path=%v",
			rt.Body, rt.QueryParams, rt.HeaderParams, rt.PathParams)
	}
	if strings.Join(rt.Deps, ",") != strings.Join(api.WorkerDeps, ",") {
		t.Errorf("source_ticket 的鉴权依赖是 %v，应为 %v", rt.Deps, api.WorkerDeps)
	}
	if rt.InSchema || rt.GoOnly || rt.Portal {
		t.Errorf("source_ticket：InSchema=%v GoOnly=%v Portal=%v（都应为假）", rt.InSchema, rt.GoOnly, rt.Portal)
	}
	if rt.Handler == nil {
		t.Error("source_ticket 没有处理器")
	}
	if _, ok := api.NewHandlers(svc)["source_ticket"]; !ok {
		t.Error("装配之后的处理器表里没有 source_ticket")
	}
}
