package ingress

import (
	"encoding/base64"
	"slices"
	"strings"
	"testing"
	"time"
)

// AtomGit 与 GitCode 的 git 接口只接受基本认证，不接受 Bearer。
// 接入层配置了平台令牌时，交给 git 的认证形式必须是基本认证，否则公开仓库也取不到源码包。
// （git 子进程环境变量的完整清单另见 TestArchiveGitEnvCarriesTheTokenOnlyInConfig。）

func TestAtomGitGitHeaderIsBasicAuth(t *testing.T) {
	const token = "tok-for-git-header-test"
	header := NewAtomGitForge("https://api.atomgit.com/api/v5", token, time.Second).gitHeader()
	want := "Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte("oauth2:"+token))
	wantEqual(t, "AtomGit 交给 git 的认证头", header, want)
	if strings.HasPrefix(header, "Authorization: Bearer") {
		t.Fatalf("交给 git 的仍是 Bearer：平台的 git 接口不接受这种形式")
	}
	if strings.Contains(header, token) {
		t.Fatalf("认证头里出现了没有编码的令牌")
	}
	// 解开之后是「oauth2:<令牌>」：登录名是固定的，不随令牌变
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(header, "Authorization: Basic "))
	if err != nil {
		t.Fatalf("认证头里的不是基本认证的编码：%v", err)
	}
	wantEqual(t, "基本认证里的内容", string(raw), "oauth2:"+token)
}

func TestArchiveGitEnvCarriesBasicAuthOnlyInTheHeader(t *testing.T) {
	const token = "tok-for-git-env-test"
	env := archiveGitEnv("/tmp/h", token)
	// 令牌只在 http.extraHeader 那一条里，并且是编码过的；别的环境变量里没有它，也没有 Bearer
	header := "GIT_CONFIG_VALUE_0=Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte("oauth2:"+token))
	if !slices.Contains(env, header) {
		t.Fatal("带令牌时子进程的环境里没有基本认证的 http.extraHeader")
	}
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		if kv != header && strings.Contains(kv, token) {
			t.Fatalf("没有编码的令牌出现在环境变量 %s 里", name)
		}
		if strings.HasPrefix(kv, "GIT_") && strings.Contains(kv, "Bearer") {
			t.Fatalf("交给 git 的认证仍是 Bearer：%s", name)
		}
	}
	// 没有令牌：不带认证头，公开仓库照常匿名取
	none := archiveGitEnv("/tmp/h", "")
	if !slices.Contains(none, "GIT_CONFIG_COUNT=0") {
		t.Fatal("没有令牌时不该给 git 配置项")
	}
	for _, kv := range none {
		if strings.HasPrefix(kv, "GIT_CONFIG_KEY_") || strings.HasPrefix(kv, "GIT_CONFIG_VALUE_") {
			t.Fatalf("没有令牌时不该有 http.extraHeader：%s", kv)
		}
	}
}

func TestGitHubGitHeaderStaysXAccessToken(t *testing.T) {
	const token = "tok-for-github-test"
	wantEqual(t, "GitHub 交给 git 的认证头", NewGitHubForge("https://api.github.com", token, time.Second).gitHeader(),
		"Authorization: Basic "+base64.StdEncoding.EncodeToString([]byte("x-access-token:"+token)))
}
