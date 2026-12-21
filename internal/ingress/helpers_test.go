package ingress

// 测试辅助：不依赖外网、不依赖真实仓库。
//
//   - 托管平台 = LocalForge（仓库是临时目录里的一个检出，评论落 _comments.jsonl），
//     外面包一层 stubForge，方便替换单个方法
//   - 控制面 = fakeControl（只实现接入层用到的三个方法，幂等约定与真控制面一致）
//   - 接入层自己的 HTTP 验签在 server_test 里测，这里直接往账本里塞投递

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

const (
	testSecret = "unit-test-webhook-secret-0123456789"
	testToken  = "unit-test-control-token-0123456789abcdef0123456789abcdef"
	testRepo   = "ohpcd-demo/hello"
	baseSHA    = "6b8b3f0a1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f"
	pushHead   = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	prHead1    = "b2c3d4e5f60718293a4b5c6d7e8f90123456789"
	prHead2    = "c3d4e5f60718293a4b5c6d7e8f901234567890a"
	openedAt   = "2026-12-03T10:10:00+08:00"
	updatedAt  = "2026-12-03T10:40:00+08:00"

	testdataDir     = "testdata"
	ciWorkflow      = ".github/workflows/ci.yml"
	releaseWorkflow = ".github/workflows/release.yml"
)

var testCtx = context.Background()

// ── 夹具 ─────────────────────────────────────────────────────

// fixture：testdata/atomgit/{name}.json，每次给一份新的（测试里随便改）。
func fixture(t *testing.T, name string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(testdataDir, "atomgit", name+".json"))
	if err != nil {
		t.Fatalf("读夹具 %s: %v", name, err)
	}
	return decodeMap(t, raw, "夹具 "+name)
}

func decodeMap(t *testing.T, raw []byte, what string) map[string]any {
	t.Helper()
	v, err := decodeJSON(raw)
	if err != nil {
		t.Fatalf("%s 不是 JSON: %v", what, err)
	}
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%s 不是对象: %s", what, pyRepr(v))
	}
	return m
}

func eventHeaderFor(name string) string {
	switch {
	case strings.HasPrefix(name, "tag_push"):
		return "Tag Push Hook"
	case strings.HasPrefix(name, "push"):
		return "Push Hook"
	case strings.HasPrefix(name, "merge_request"):
		return "Merge Request Hook"
	case strings.HasPrefix(name, "note"):
		return "Note Hook"
	}
	panic("不认识的夹具名 " + name)
}

// guessHeader：改过的载荷没法按名字推请求头——object_attributes 里带 note 的当评论事件，
// 其余带 object_attributes 的当合并请求事件，再其余当 push。
func guessHeader(payload map[string]any) string {
	oa, ok := payload["object_attributes"].(map[string]any)
	if !ok {
		return "Push Hook"
	}
	if _, has := oa["note"]; has {
		return "Note Hook"
	}
	return "Merge Request Hook"
}

// 与真控制面 workflow.PULL_REQUEST_DEFAULT_TYPES 相同
var prDefaultTypes = map[string]bool{"opened": true, "synchronize": true, "reopened": true}

// declineReason：按 testdata/repos 里两个 workflow 的 `on:` 判：false = 触发，否则是不触发的原因。
// 原因串照真控制面的原话。
func declineReason(path string, event map[string]any) (string, bool) {
	name := pyStr(event["name"])
	ref := pyStr(or(event["ref"], ""))
	short := ref
	if i := strings.LastIndex(ref, "/"); i >= 0 {
		short = ref[i+1:]
	}
	if strings.HasSuffix(path, "release.yml") { // on: push: tags: ["v*"]
		switch {
		case name != "push":
			return "event_name", true
		case !strings.HasPrefix(ref, "refs/tags/"):
			return "branches", true
		case !strings.HasPrefix(short, "v"):
			return "tags", true
		}
		return "", false
	}
	// ci.yml: on: push: branches: [main] + pull_request（默认 types）+ workflow_dispatch
	switch name {
	case "workflow_dispatch":
		return "", false
	case "push":
		if strings.HasPrefix(ref, "refs/tags/") {
			return "tags", true
		}
		if short != "main" {
			return "branches", true
		}
		return "", false
	case "pull_request":
		if action, _ := event["action"].(string); prDefaultTypes[action] {
			return "", false
		}
		return "types", true
	}
	return "event_name", true
}

// ── 假控制面 ─────────────────────────────────────────────────

// fakeControl：按 (delivery_id, workflow 路径) 幂等——与真控制面同一约定。
// 触不触发由 declineReason 按 testdata/repos 两个 workflow 的 `on:` 判；declined 里的是测试额外
// 强制不触发的。假控制面是照着真控制面手写的，会不会走样由 `ohpcd-scheduler smoke ingress` 冒烟脚本对着真的控制面验。
type fakeControl struct {
	runs       map[string]map[string]any
	cancelled  []string
	created    []map[string]any
	declined   map[string]bool
	failTimes  int                                                             // 接下来这么多次建 run 报错（模拟控制面不可用）
	rejectWith *ControlError                                                   // 设了就每次建 run 都报这个错（模拟 4xx）
	accept     func(path string, event map[string]any) (string, bool)          // 设了就用它代替 declineReason 判触不触发
	getRun     func(ctx context.Context, runID string) (map[string]any, error) // 设了就用它代替查 run
	n          int
}

func newFakeControl() *fakeControl {
	return &fakeControl{runs: map[string]map[string]any{}, declined: map[string]bool{}}
}

func (c *fakeControl) CreateRun(ctx context.Context, provider, repo string, event map[string]any, workflowPath, workflowContent, tenantID string) (bool, any, any, bool, error) {
	if c.failTimes > 0 {
		c.failTimes--
		return false, nil, nil, false, &ControlError{503, "模拟控制面不可用"}
	}
	if c.rejectWith != nil {
		return false, nil, nil, false, &ControlError{c.rejectWith.Status, c.rejectWith.Err}
	}
	c.created = append(c.created, map[string]any{
		"provider": provider, "repo": repo, "event": event, "path": workflowPath, "content": workflowContent,
	})
	key := pyStr(event["delivery_id"]) + "\x00" + workflowPath
	for _, run := range c.runs {
		if run["_key"] == key {
			return false, "duplicate", publicRun(run), true, nil
		}
	}
	why, off := "", false
	if c.declined[workflowPath] {
		why, off = "declined", true
	} else if c.accept != nil {
		why, off = c.accept(workflowPath, event)
	} else {
		why, off = declineReason(workflowPath, event)
	}
	if off {
		return false, why, nil, false, nil
	}
	c.n++
	run := map[string]any{
		"run_id": fmt.Sprintf("run-%d", c.n), "run_number": int64(c.n), "status": "queued", "conclusion": nil,
		"head_sha": event["head_sha"], "display_title": or(event["display_title"], ""),
		"event_name": event["name"], "workflow_path": workflowPath,
		"jobs": []any{map[string]any{
			"key": "hello", "name": "hello", "status": "queued", "conclusion": nil,
			"started_at": nil, "completed_at": nil,
		}},
		"_key": key,
	}
	c.runs[pyStr(run["run_id"])] = run
	return true, nil, publicRun(run), false, nil
}

func publicRun(run map[string]any) map[string]any {
	out := make(map[string]any, len(run))
	for k, v := range run {
		if !strings.HasPrefix(k, "_") {
			out[k] = v
		}
	}
	return out
}

func (c *fakeControl) GetRun(ctx context.Context, runID string) (map[string]any, error) {
	if c.getRun != nil {
		return c.getRun(ctx, runID)
	}
	run, ok := c.runs[runID]
	if !ok {
		return nil, &ControlError{404, "run 不存在"}
	}
	return publicRun(run), nil
}

func (c *fakeControl) CancelRun(ctx context.Context, runID, reason string) (map[string]any, error) {
	c.cancelled = append(c.cancelled, runID)
	c.runs[runID]["status"] = "completed"
	c.runs[runID]["conclusion"] = "cancelled"
	return publicRun(c.runs[runID]), nil
}

func (c *fakeControl) Close() error { return nil }

// 测试辅助
func (c *fakeControl) start(runID string) { c.runs[runID]["status"] = "in_progress" }
func (c *fakeControl) finish(runID, conclusion string) {
	c.runs[runID]["status"] = "completed"
	c.runs[runID]["conclusion"] = conclusion
}

// ── 可替换方法的托管平台 ───────────────────────────────────────

// stubForge：内嵌一个真的适配器（LocalForge），哪个方法被换了就走换的那个。
type stubForge struct {
	Forge
	listWorkflows    func(ctx context.Context, repo, ref, workflowDir string) ([]string, error)
	readFile         func(ctx context.Context, repo, path, ref string) (*string, error)
	pullRequestFiles func(ctx context.Context, repo string, number int64) ([]string, error)
	userPermission   func(ctx context.Context, repo, username string) (*string, error)
	resolveSHA       func(ctx context.Context, repo, ref string) (*string, error)
	repoLookup       func(ctx context.Context, repo string) (*RepoInfo, error)
	listPRComments   func(ctx context.Context, repo string, number int64) ([]map[string]any, error)
	postPRComment    func(ctx context.Context, repo string, number int64, body string) (*int64, error)
	updatePRComment  func(ctx context.Context, repo string, number int64, commentID int64, body string) (bool, error)
	archive          func(ctx context.Context, repo, sha, ref string, pr int64) (*Archive, error)
	// 漏事件对账要用的三个查询（ForgeHeads）。不设时转给内嵌的适配器；它也列不出分支头（本地目录）→ 报错
	branchHeads func(ctx context.Context, repo string) ([]BranchHead, error)
	openPulls   func(ctx context.Context, repo string) ([]PullHead, error)
	commitFacts func(ctx context.Context, repo, sha string) (*CommitFacts, error)
}

// headsUnsupported：替身没有配对账用的查询，内嵌的适配器（本地目录）也没有。
var headsUnsupported = &ForgeError{0, "这个适配器列不出分支头"}

func (s *stubForge) BranchHeads(ctx context.Context, repo string) ([]BranchHead, error) {
	if s.branchHeads != nil {
		return s.branchHeads(ctx, repo)
	}
	if inner, ok := s.Forge.(ForgeHeads); ok {
		return inner.BranchHeads(ctx, repo)
	}
	return nil, headsUnsupported
}

func (s *stubForge) OpenPullHeads(ctx context.Context, repo string) ([]PullHead, error) {
	if s.openPulls != nil {
		return s.openPulls(ctx, repo)
	}
	if inner, ok := s.Forge.(ForgeHeads); ok {
		return inner.OpenPullHeads(ctx, repo)
	}
	return nil, headsUnsupported
}

func (s *stubForge) CommitFacts(ctx context.Context, repo, sha string) (*CommitFacts, error) {
	if s.commitFacts != nil {
		return s.commitFacts(ctx, repo, sha)
	}
	if inner, ok := s.Forge.(ForgeHeads); ok {
		return inner.CommitFacts(ctx, repo, sha)
	}
	return nil, headsUnsupported
}

func (s *stubForge) ListWorkflows(ctx context.Context, repo, ref, workflowDir string) ([]string, error) {
	if s.listWorkflows != nil {
		return s.listWorkflows(ctx, repo, ref, workflowDir)
	}
	return s.Forge.ListWorkflows(ctx, repo, ref, workflowDir)
}

func (s *stubForge) ReadFile(ctx context.Context, repo, path, ref string) (*string, error) {
	if s.readFile != nil {
		return s.readFile(ctx, repo, path, ref)
	}
	return s.Forge.ReadFile(ctx, repo, path, ref)
}

func (s *stubForge) PullRequestFiles(ctx context.Context, repo string, number int64) ([]string, error) {
	if s.pullRequestFiles != nil {
		return s.pullRequestFiles(ctx, repo, number)
	}
	return s.Forge.PullRequestFiles(ctx, repo, number)
}

func (s *stubForge) UserPermission(ctx context.Context, repo, username string) (*string, error) {
	if s.userPermission != nil {
		return s.userPermission(ctx, repo, username)
	}
	return s.Forge.UserPermission(ctx, repo, username)
}

func (s *stubForge) ResolveSHA(ctx context.Context, repo, ref string) (*string, error) {
	if s.resolveSHA != nil {
		return s.resolveSHA(ctx, repo, ref)
	}
	return s.Forge.ResolveSHA(ctx, repo, ref)
}

func (s *stubForge) RepoLookup(ctx context.Context, repo string) (*RepoInfo, error) {
	if s.repoLookup != nil {
		return s.repoLookup(ctx, repo)
	}
	return s.Forge.RepoLookup(ctx, repo)
}

func (s *stubForge) ListPRComments(ctx context.Context, repo string, number int64) ([]map[string]any, error) {
	if s.listPRComments != nil {
		return s.listPRComments(ctx, repo, number)
	}
	return s.Forge.ListPRComments(ctx, repo, number)
}

func (s *stubForge) PostPRComment(ctx context.Context, repo string, number int64, body string) (*int64, error) {
	if s.postPRComment != nil {
		return s.postPRComment(ctx, repo, number, body)
	}
	return s.Forge.PostPRComment(ctx, repo, number, body)
}

func (s *stubForge) UpdatePRComment(ctx context.Context, repo string, number int64, commentID int64, body string) (bool, error) {
	if s.updatePRComment != nil {
		return s.updatePRComment(ctx, repo, number, commentID, body)
	}
	return s.Forge.UpdatePRComment(ctx, repo, number, commentID, body)
}

func (s *stubForge) Archive(ctx context.Context, repo, sha, ref string, pr int64) (*Archive, error) {
	if s.archive != nil {
		return s.archive(ctx, repo, sha, ref, pr)
	}
	return s.Forge.Archive(ctx, repo, sha, ref, pr)
}

// ── harness ─────────────────────────────────────────────────

// makeConfig：测试用的一组配置取值，经 LoadConfig 走一遍（顺带验缺省值）。
// 夹具里的控制面地址是「不在本机的明文 http」（control.invalid，并不会真的去连）：接入层对这种地址要求 https，
// 除非明确放行，所以这里带上放行的开关；这条规矩本身在 security_s05_test.go 里测。
func makeConfig(t *testing.T, root string, overrides map[string]string) *Config {
	t.Helper()
	env := map[string]string{
		"OHPCD_WEBHOOK_ENV":                   "test",
		"OHPCD_WEBHOOK_DB_PATH":               filepath.Join(root, "engine.db"),
		"OHPCD_WEBHOOK_CONTROL_BASE_URL":      "http://control.invalid",
		"OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP":   "1",
		"OHPCD_WEBHOOK_CONTROL_TOKEN":         testToken,
		"OHPCD_WEBHOOK_WEBHOOK_SECRET":        testSecret,
		"OHPCD_WEBHOOK_FORGE_MODE":            "local",
		"OHPCD_WEBHOOK_LOCAL_ROOT":            filepath.Join(root, "forge"),
		"OHPCD_WEBHOOK_LOCAL_WRITERS":         "zhangsan",
		"OHPCD_WEBHOOK_LOOPS_ENABLED":         "false",
		"OHPCD_WEBHOOK_POLL_INTERVAL_SECONDS": "0.2",
	}
	for k, v := range overrides {
		env[k] = v
	}
	cfg, err := LoadConfig(func(name string) (string, bool) {
		v, ok := env[name]
		return v, ok
	})
	if err != nil {
		t.Fatalf("测试配置没过校验: %v", err)
	}
	return cfg
}

type harness struct {
	cfg     *Config
	store   *Store
	control *fakeControl
	local   *LocalForge
	forge   *stubForge
	engine  *Engine
}

// newHarness：临时目录 + 小库 + 假控制面 + 本地仓库（testdata/repos 里的 ohpcd-demo/hello 拷一份）。
func newHarness(t *testing.T, overrides map[string]string) *harness {
	t.Helper()
	root := t.TempDir()
	cfg := makeConfig(t, root, overrides)
	store, err := OpenStore(cfg.DBPath, cfg.RepoProvider) // 与 NewRuntime 一样：小库的缺省平台跟着配置走
	if err != nil {
		t.Fatalf("打开小库: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	copyTree(t, filepath.Join(testdataDir, "repos", filepath.FromSlash(testRepo)),
		filepath.Join(cfg.LocalRoot, filepath.FromSlash(testRepo)))
	control := newFakeControl()
	local := NewLocalForge(cfg.LocalRoot, cfg.LocalWriters)
	forge := &stubForge{Forge: local}
	h := &harness{cfg: cfg, store: store, control: control, local: local, forge: forge}
	h.engine = NewEngine(cfg, store, forge, control, testLogger(t))
	return h
}

func testLogger(t *testing.T) *logx.Logger {
	if testing.Verbose() {
		return logx.New(os.Stderr, logx.Debug, nil)
	}
	return logx.New(io.Discard, logx.Error, nil)
}

func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, raw, 0o644)
	})
	if err != nil {
		t.Fatalf("拷夹具仓库 %s → %s: %v", src, dst, err)
	}
}

// feed：把一条载荷当成刚收到的 webhook 落进账本，返回 delivery_id。header 空就按载荷推（guessHeader）。
func feed(t *testing.T, h *harness, deliveryID, header string, payload map[string]any) string {
	t.Helper()
	if header == "" {
		header = guessHeader(payload)
	}
	raw, err := marshalBody(payload)
	if err != nil {
		t.Fatalf("序列化载荷: %v", err)
	}
	inserted, err := h.store.InsertDelivery(DeliveryInsert{
		DeliveryID: deliveryID, Source: "atomgit", EventHeader: header, Payload: string(raw),
	})
	if err != nil || !inserted {
		t.Fatalf("落投递 %s: inserted=%v err=%v", deliveryID, inserted, err)
	}
	return deliveryID
}

// feedFixture：feed 的按名字取夹具版（请求头按夹具名推）。
func feedFixture(t *testing.T, h *harness, name, deliveryID string) string {
	t.Helper()
	return feed(t, h, deliveryID, eventHeaderFor(name), fixture(t, name))
}

// tick：引擎处理一格到期投递。
func tick(t *testing.T, h *harness) {
	t.Helper()
	h.engine.ProcessDue(testCtx)
}

// commentEvents：LocalForge 评论事件日志（post / patch 各一行）。
func commentEvents(t *testing.T, h *harness) []map[string]any {
	t.Helper()
	events, err := h.local.events()
	if err != nil {
		t.Fatalf("读评论日志: %v", err)
	}
	return events
}

func ops(events []map[string]any) []string {
	out := make([]string, 0, len(events))
	for _, e := range events {
		out = append(out, pyStr(e["op"]))
	}
	return out
}

// ── 断言 ─────────────────────────────────────────────────────

func mustDelivery(t *testing.T, h *harness, did string) *Delivery {
	t.Helper()
	row, err := h.store.GetDelivery(did)
	if err != nil || row == nil {
		t.Fatalf("取投递 %s: row=%v err=%v", did, row, err)
	}
	return row
}

func mustRun(t *testing.T, h *harness, runID string) *Run {
	t.Helper()
	row, err := h.store.GetRun(runID)
	if err != nil || row == nil {
		t.Fatalf("取 run %s: row=%v err=%v", runID, row, err)
	}
	return row
}

// wantState：投递的终态/当前状态；返回这一行方便接着断言。
func wantState(t *testing.T, h *harness, did, state string) *Delivery {
	t.Helper()
	row := mustDelivery(t, h, did)
	if row.State != state {
		t.Fatalf("投递 %s 的 state = %q（要 %q）；reason=%q attempts=%d", did, row.State, state, deref(row.Reason), row.Attempts)
	}
	return row
}

func wantReason(t *testing.T, what string, got *string, want string) {
	t.Helper()
	if deref(got) != want {
		t.Fatalf("%s 的 reason = %q（要 %q）", what, deref(got), want)
	}
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func i64p(n int64) *int64 { return &n }

// wantEqual：深比较（类型也要一样）。
func wantEqual(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s = %s（要 %s）", what, pyRepr(got), pyRepr(want))
	}
}

// wantJSON：按 JSON 序列化后比较——json.Number 与 int64、[]string 与 []any 算相等。
func wantJSON(t *testing.T, what string, got, want any) {
	t.Helper()
	g, gerr := marshalBody(got)
	w, werr := marshalBody(want)
	if gerr != nil || werr != nil || string(g) != string(w) {
		t.Fatalf("%s = %s（要 %s）", what, g, w)
	}
}

func wantNumber(t *testing.T, what string, got any, want int64) {
	t.Helper()
	if p, ok := got.(*int64); ok { // 账本里的整数列（NULL 的话解出来是 0，照样不等于 want）
		got = int64(0)
		if p != nil {
			got = *p
		}
	}
	n, err := pyInt(got)
	if err != nil || n != want {
		t.Fatalf("%s = %s（要 %d）", what, pyRepr(got), want)
	}
}

func wantBool(t *testing.T, what string, got any, want bool) {
	t.Helper()
	b, ok := got.(bool)
	if !ok || b != want {
		t.Fatalf("%s = %s（要 %v）", what, pyRepr(got), want)
	}
}

// wantNilPtr：账本里的可空列。注意不能拿 wantNil 查指针——类型化的 nil 指针装进 any 就不是 nil 了。
func wantNilPtr[T any](t *testing.T, what string, p *T) {
	t.Helper()
	if p != nil {
		t.Fatalf("%s = %v（要 NULL）", what, *p)
	}
}

func wantNil(t *testing.T, what string, got any) {
	t.Helper()
	if got != nil {
		t.Fatalf("%s = %s（要 None）", what, pyRepr(got))
	}
}

func wantContains(t *testing.T, what, got, sub string) {
	t.Helper()
	if !strings.Contains(got, sub) {
		t.Fatalf("%s = %q（要包含 %q）", what, got, sub)
	}
}

func wantNoError(t *testing.T, what string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: 没料到出错 %v", what, err)
	}
}

// wantError：拿到的是哪一类错（classOf）→ 返回这个 error 接着断言内容。
func wantError(t *testing.T, what, class string, err error) error {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: 没料到成功（要 %s）", what, class)
	}
	if classOf(err) != class {
		t.Fatalf("%s: 错的类型 = %s（要 %s）: %v", what, classOf(err), class, err)
	}
	return err
}

func eventOf(t *testing.T, call map[string]any) map[string]any {
	t.Helper()
	ev, ok := call["event"].(map[string]any)
	if !ok {
		t.Fatalf("控制面收到的 event 不是对象: %s", pyRepr(call["event"]))
	}
	return ev
}

// lastEvent：假控制面最后一次建 run 收到的事件体。
func lastEvent(t *testing.T, h *harness) map[string]any {
	t.Helper()
	if len(h.control.created) == 0 {
		t.Fatal("控制面一次都没被调用")
	}
	return eventOf(t, h.control.created[len(h.control.created)-1])
}

func prHead(t *testing.T, h *harness, number int64) string {
	t.Helper()
	sha, err := h.store.PRHead(SourceAtomGit, testRepo, number)
	if err != nil {
		t.Fatalf("取 PR 头: %v", err)
	}
	return deref(sha)
}

func prComments(t *testing.T, h *harness, number int64) []map[string]any {
	t.Helper()
	comments, err := h.forge.ListPRComments(testCtx, testRepo, number)
	if err != nil {
		t.Fatalf("取 PR 评论: %v", err)
	}
	return comments
}

// jsonBytes：给 HTTP 请求体用的序列化（不转义非 ASCII）。
func jsonBytes(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := marshalBody(v)
	if err != nil {
		t.Fatalf("序列化: %v", err)
	}
	return raw
}
