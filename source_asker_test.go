package ci

// 「问接入层」的入口（交给了内核，仓库目录的刷新循环用）：出站客户端的答案原样转成刷新循环要的形状，出错不改（不连库）。

import (
	"context"
	"errors"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
)

// sourceQuerierFunc：把函数当成「问接入层」的那一步。
type sourceQuerierFunc func(ctx context.Context, repo, provider string) (*dispatch.SourceDirect, error)

func (f sourceQuerierFunc) RepoSourceDirect(ctx context.Context, repo, provider string) (*dispatch.SourceDirect, error) {
	return f(ctx, repo, provider)
}

func (f sourceQuerierFunc) IngressConfigured() bool { return true }

func TestSourceAskerCarriesEveryField(t *testing.T) {
	answer := dispatch.SourceDirect{
		Provider: "github", Visibility: "private", Supported: true, Method: "archive",
		ArchiveURLPrefix: "https://codeload.example.invalid/o/hello/tar.gz/",
	}
	got, err := sourceAsker{calls: sourceQuerierFunc(func(_ context.Context, repo, provider string) (*dispatch.SourceDirect, error) {
		if repo != "o/hello" || provider != "github" {
			t.Errorf("问接入层时应当带上仓库与平台，得到 %q / %q", repo, provider)
		}
		return &answer, nil
	})}.RepoSourceDirect(context.Background(), "o/hello", "github")
	if err != nil {
		t.Fatalf("RepoSourceDirect：%v", err)
	}
	if got.Provider != answer.Provider || got.Visibility != answer.Visibility || got.Supported != answer.Supported ||
		got.Method != answer.Method || got.ArchiveURLPrefix != answer.ArchiveURLPrefix || got.GitURL != answer.GitURL {
		t.Errorf("答案没有原样转过去：得到 %+v，应为 %+v", *got, answer)
	}
}

func TestSourceAskerPassesErrorsThrough(t *testing.T) {
	// 接入层没配是 503；接入层连不上是 502——都不改，由刷新循环记进等待期
	for _, c := range []struct {
		status int
		code   string
	}{
		{503, "ingress_not_configured"},
		{502, "ingress_unreachable"},
	} {
		boom := domain.NewError(c.status, c.code, "占位文案")
		_, err := sourceAsker{calls: sourceQuerierFunc(func(context.Context, string, string) (*dispatch.SourceDirect, error) {
			return nil, boom
		})}.RepoSourceDirect(context.Background(), "o/hello", "github")
		de, ok := domain.AsError(err)
		if !ok || de.Status != c.status || de.Code != c.code {
			t.Errorf("出错时应当原样交回 %d %s，得到 %v", c.status, c.code, err)
		}
	}
	plain := errors.New("别的错")
	_, err := sourceAsker{calls: sourceQuerierFunc(func(context.Context, string, string) (*dispatch.SourceDirect, error) {
		return nil, plain
	})}.RepoSourceDirect(context.Background(), "o/hello", "github")
	if !errors.Is(err, plain) {
		t.Errorf("业务错误之外的错也应当原样交回，得到 %v", err)
	}
}

// 接入层没配时，刷新循环不去问（repos.SourceAskReady）。
func TestSourceAskerIsReadyOnlyWithIngress(t *testing.T) {
	calls := &dispatch.Service{Config: &dispatch.Config{}}
	if (sourceAsker{calls: calls}).SourceAskReady() {
		t.Error("接入层没配时不应去问")
	}
	calls.Config = &dispatch.Config{IngressURL: "https://ingress.example", IngressToken: "占位令牌"}
	if !(sourceAsker{calls: calls}).SourceAskReady() {
		t.Error("接入层配齐了应当去问")
	}
}
