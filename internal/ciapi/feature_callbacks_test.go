package ciapi

import (
	"context"
	"testing"

	pgx "github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/credential"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/scheduler"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 认领之后加在应答末尾的项：CI 的登记（claimTail）只给可以直连取源码的 CI 作业——source 里是取法、平台与地址。
// 不是 CI 的任务、合并请求触发的作业、工位讲的是旧协议时返回 nil（应答里没有这一项）。
func TestClaimTail_GivesSourceOnlyForDirectSourceJobs(t *testing.T) {
	private := &repos.SourceDirectFacts{RepoID: sdRepoID, Provider: "github", Visibility: "private",
		Supported: true, Method: "archive", ArchiveURLPrefix: "https://codeload.github.com/ohpcd/demo/tar.gz/"}
	public := &repos.SourceDirectFacts{RepoID: sdRepoID, Provider: "github", Visibility: "public",
		Supported: true, Method: "archive", ArchiveURLPrefix: "https://codeload.github.com/ohpcd/demo/tar.gz/"}
	facts := private
	h := newHandlers(nil, &Services{SourceDirect: true})
	h.sourceDirect = &sourceDirectStubs{
		groupSwitch: func(context.Context, pgx.Tx, string) (bool, error) { return true, nil },
		repoFacts: func(context.Context, pgx.Tx, string, string, string) (*repos.SourceDirectFacts, error) {
			return facts, nil
		},
	}
	ciKind := "ci.actions"
	claimed := &lease.ClaimedTask{TaskID: saTask, FencingToken: 7}
	worker := &credential.WorkerIdentity{WorkerID: saWorker, TenantID: "tenant-1"}
	for _, c := range []struct {
		what     string
		kind     *string
		minor    int
		public   bool
		wantURL  string
		noSource bool
	}{
		{what: "私有仓库的作业、可以直连", kind: &ciKind, minor: 12},
		{what: "公开仓库的作业、可以直连", kind: &ciKind, minor: 12, public: true,
			wantURL: "https://codeload.github.com/ohpcd/demo/tar.gz/" + saSHA},
		{what: "工位讲的是 1.1", kind: &ciKind, minor: 11, noSource: true},
		{what: "不是 CI 的任务", minor: 12, noSource: true},
	} {
		facts = private
		if c.public {
			facts = public
		}
		worker.ProtocolMinor = c.minor
		supplement, err := h.claimTail(context.Background(), nil, claimed, &scheduler.Task{Type: c.kind, Payload: sdPayload("push")}, worker)
		if err != nil {
			t.Fatalf("%s：%v", c.what, err)
		}
		if c.noSource {
			if supplement != nil {
				t.Errorf("%s：不应补充，得到 %+v", c.what, supplement)
			}
			continue
		}
		if supplement == nil || supplement.Tail == nil || supplement.Task != nil || supplement.Response != nil || len(supplement.Audit) != 0 {
			t.Fatalf("%s：应当只补充应答末尾的项，得到 %+v", c.what, supplement)
		}
		if keys := supplement.Tail.Keys; len(keys) != 1 || keys[0] != "source" {
			t.Fatalf("%s：应答末尾的项应当只有 source，得到 %v", c.what, keys)
		}
		source, _ := supplement.Tail.Get("source")
		want := py.NewOD("mode", "direct", "provider", "github", "method", "archive", "fallback", "relay")
		if c.wantURL != "" {
			want.Set("url", c.wantURL)
		}
		apitest.Want(t, c.what+"的 source", source, want)
	}
	// 没有服务对象（不连库的单测直接建的一组处理器）：当作总开关关着
	if supplement, err := (&handlers{}).claimTail(context.Background(), nil, claimed, &scheduler.Task{Type: &ciKind, Payload: sdPayload("push")},
		&credential.WorkerIdentity{ProtocolMinor: 12}); err != nil || supplement != nil {
		t.Errorf("没有服务对象时不应补充，得到 %+v, %v", supplement, err)
	}
}
