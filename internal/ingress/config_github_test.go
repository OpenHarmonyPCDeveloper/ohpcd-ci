package ingress

// GitHub 来源的配置项与「启用了哪些来源」（都是 Go 版自己的）。

import (
	"strings"
	"testing"
)

const githubTokenOK = "ghp-unit-test-token-0123456789" // 27 字节，够下限

func TestGitHubSourcesByDefault(t *testing.T) {
	// atomgit 模式、没配 GitHub 令牌：只有 atomgit（缺省配置下 /webhook/github 还是 404）
	cfg := loadConfigOK(t, nil)
	wantEqual(t, "缺省的来源", cfg.Sources, []string{SourceAtomGit})
	wantEqual(t, "atomgit 启用", cfg.SourceEnabled(SourceAtomGit), true)
	wantEqual(t, "github 没启用", cfg.SourceEnabled(SourceGitHub), false)
	wantEqual(t, "github_api_base 缺省", cfg.GitHubAPIBase, "https://api.github.com")
	wantEqual(t, "github_git_base_url 缺省", cfg.GitHubGitBaseURL, "https://github.com")
	wantEqual(t, "github_token 缺省", cfg.GitHubToken, "")

	// 配了令牌：github 跟着启用
	cfg = loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_GITHUB_TOKEN": githubTokenOK})
	wantEqual(t, "配了令牌的来源", cfg.Sources, []string{SourceAtomGit, SourceGitHub})

	// 本地目录模式：两个平台都启用（仓库都是本地目录，测试环境里两个平台的投递都能走通）
	cfg = loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_FORGE_MODE": "local", "OHPCD_WEBHOOK_LOCAL_ROOT": "/tmp/r"})
	wantEqual(t, "本地目录模式的来源", cfg.Sources, []string{SourceAtomGit, SourceGitHub})

	// 没经 LoadConfig 的配置按同样的缺省规则算
	hand := &Config{}
	wantEqual(t, "手写配置：atomgit", hand.SourceEnabled(SourceAtomGit), true)
	wantEqual(t, "手写配置：github", hand.SourceEnabled(SourceGitHub), false)
	hand.ForgeMode = "local"
	wantEqual(t, "手写配置（本地目录模式）：github", hand.SourceEnabled(SourceGitHub), true)
}

func TestSourcesCanBeSetExplicitly(t *testing.T) {
	cfg := loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_SOURCES": " GitHub , atomgit , github ,, "})
	wantEqual(t, "去空白、转小写、去重、按字母序", cfg.Sources, []string{SourceAtomGit, SourceGitHub})

	// 只开 github：atomgit 的地址反而关掉
	cfg = loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_SOURCES": "github"})
	wantEqual(t, "只开 github", cfg.Sources, []string{SourceGitHub})
	wantEqual(t, "atomgit 的地址关掉", cfg.SourceEnabled(SourceAtomGit), false)

	// 显式开了没配令牌的 github（只读公开仓库）：照办，不报错
	cfg = loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_SOURCES": "atomgit,github"})
	wantEqual(t, "没配令牌也照办", cfg.SourceEnabled(SourceGitHub), true)

	// 设了但等于没写：按缺省
	cfg = loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_SOURCES": " , ,"})
	wantEqual(t, "空列表按缺省", cfg.Sources, []string{SourceAtomGit})

	// 不认识的来源：报错，且不回显写进去的值
	err := loadConfigErr(t, map[string]string{"OHPCD_WEBHOOK_SOURCES": "atomgit, gitlab"}).Error()
	wantContains(t, "不认识的来源", err, "sources 只能是 atomgit / github")
	wantEqual(t, "不回显输入值", strings.Contains(err, "gitlab"), false)
}

func TestGitHubAddressesAreChecked(t *testing.T) {
	// 接口地址可以带路径前缀（GitHub 企业版的 /api/v3）
	cfg := loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_GITHUB_API_BASE": "https://ghe.example.test/api/v3/"})
	wantEqual(t, "github_api_base", cfg.GitHubAPIBase, "https://ghe.example.test/api/v3")
	for _, bad := range []string{"https://api.github.com?x=1", "https://api.github.com/#frag", "https://u:p@" + "api.github.com", "api.github.com", "ftp://api.github.com"} {
		wantContains(t, "github_api_base="+bad, loadConfigErr(t,
			map[string]string{"OHPCD_WEBHOOK_GITHUB_API_BASE": bad}).Error(), "github_api_base")
	}
	// git 地址只写协议 + 主机：/<owner>/<repo>.git 由接入层拼
	cfg = loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_GITHUB_GIT_BASE_URL": " https://ghe.example.test/ "})
	wantEqual(t, "github_git_base_url", cfg.GitHubGitBaseURL, "https://ghe.example.test")
	for _, bad := range []string{"https://github.com/owner", "https://x-access-token:t@" + "github.com", "github.com", "https://github.com?x=1"} {
		wantContains(t, "github_git_base_url="+bad, loadConfigErr(t,
			map[string]string{"OHPCD_WEBHOOK_GITHUB_GIT_BASE_URL": bad}).Error(), "github_git_base_url")
	}
}

func TestGitHubTokenQualityIsChecked(t *testing.T) {
	err := loadConfigErr(t, map[string]string{"OHPCD_WEBHOOK_GITHUB_TOKEN": "tooshort"}).Error()
	wantContains(t, "太短", err, "github_token")
	wantEqual(t, "不回显输入值", strings.Contains(err, "tooshort"), false)
	// 示例值
	err = loadConfigErr(t, map[string]string{"OHPCD_WEBHOOK_GITHUB_TOKEN": "password"}).Error()
	wantContains(t, "示例值", err, "github_token")
}
