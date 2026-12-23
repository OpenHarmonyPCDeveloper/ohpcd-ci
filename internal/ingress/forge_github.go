package ingress

// GitHub 的托管平台适配器（Go 版自己的；Python 版只认 AtomGit）。
//
// 接口形状以 GitHub REST 文档为准（docs.github.com/en/rest）：
//   - 取文件：GET /repos/{owner}/{repo}/contents/{path}?ref=<分支|标签|提交号>——与 AtomGit 同形（内容 base64）；
//   - PR 变更文件：GET /repos/{owner}/{repo}/pulls/{number}/files（每一项的 filename）；
//   - 用户权限：GET /repos/{owner}/{repo}/collaborators/{username}/permission——permission 是 read / write / admin …；
//   - 解析 ref：GET /repos/{owner}/{repo}/commits/{ref}（分支、标签、提交号都行；404 = 没有）；
//   - 查某个提交在不在：GET /repos/{owner}/{repo}/commits/{sha}；
//   - 仓库详情：GET /repos/{owner}/{repo}——默认分支在这里。GitHub 的分支表不标记哪一条是默认分支（与 AtomGit 不同），
//     所以「仓库在不在、默认分支是什么」这一条要重写；
//   - PR 评论：GET / POST /repos/{owner}/{repo}/issues/{number}/comments、PATCH /repos/{owner}/{repo}/issues/comments/{id}
//     （合并请求在 GitHub 的接口里也是议题）；
//   - 合并请求详情：GET /repos/{owner}/{repo}/pulls/{number}——按提交取源码包时问头提交在哪个仓库（fork 上的合并请求）；
//   - 漏事件对账用的三条（分支表、打开着的合并请求、提交详情）与 AtomGit 同路径，直接用 AtomGitForge 的实现
//     （见 forge.go 的 BranchHeads / OpenPullHeads / CommitFacts：GitHub 的字段名都在候选里）。
//
// 与 AtomGit 同形的那几条直接用 AtomGitForge 的实现：GitHubForge 内嵌它，只换请求头（Accept、接口版本），
// 重写默认分支查询与评论接口，按提交取源码包换成 GitHub 的 git 地址与令牌交法。
//
// GitHub 有 commit statuses / check-runs 接口（AtomGit 没有），但回写目前两个平台都走 PR 评论这一条路。

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

// githubAPIVersion：请求头 X-GitHub-Api-Version 的值。钉住一个版本，应答的形状才不随 GitHub 的缺省版本变。
const githubAPIVersion = "2022-11-28"

type GitHubForge struct {
	*AtomGitForge
}

// NewGitHubForge：apiBase 是 GitHub 的接口基址（可以带路径前缀，企业版是 …/api/v3），token 是访问令牌（可以没有：
// 只能读公开仓库，限流很紧）。按提交取源码包用的 git 地址基址与缓存在此之后另设（同 AtomGitForge 的 archiveBase /
// archiveCache，见 NewRuntime）。
func NewGitHubForge(apiBase, token string, timeout time.Duration) *GitHubForge {
	inner := NewAtomGitForge(apiBase, token, timeout)
	inner.extraHeaders = map[string]string{
		"Accept":               "application/vnd.github+json",
		"X-GitHub-Api-Version": githubAPIVersion,
	}
	if token != "" {
		// git 走 HTTPS 时令牌的交法（actions/checkout 也是这一种）：x-access-token:<令牌> 的基本认证。
		// 它只经 GIT_CONFIG_* 环境变量交给 git，不进命令行参数
		inner.gitAuth = basicAuthHeader("x-access-token", token)
	}
	f := &GitHubForge{AtomGitForge: inner}
	// 按提交取源码包先确认仓库在：走下面重写的 RepoLookup（仓库详情），不去列分支表
	inner.archiveLookup = f.RepoLookup
	return f
}

// withToken：同一个 GitHub、换一枚令牌的适配器（接入层按仓库取令牌时用，见 forge_token.go）。接口地址、超时、源码包的
// 地址与缓存与原来共用，只换令牌与跟着令牌走的三处：请求头里的令牌；git 取源码包用的认证头（没有令牌时留空，只取得
// 到公开仓库）；「按提交取源码包前先确认仓库在」的查询指到新造的这一个上。「合并请求的头提交在哪个仓库」与
// 「本账号的用户名」各自一份——它们与令牌对应的账号有关。调用方拿到的这一个不再改，可以并发用。
func (f *GitHubForge) withToken(token string) *GitHubForge {
	if token == f.token {
		return f
	}
	inner := f.AtomGitForge.withToken(token)
	inner.gitAuth = ""
	if token != "" {
		inner.gitAuth = basicAuthHeader("x-access-token", token)
	}
	g := &GitHubForge{AtomGitForge: inner}
	inner.archiveLookup = g.RepoLookup
	return g
}

// RepoLookup：仓库详情 → 默认分支与它当前的提交号。404（仓库不存在，或令牌无权看到它）→ (nil, nil)；
// 空仓库解析不出提交号时 DefaultSHA 为空。
func (f *GitHubForge) RepoLookup(ctx context.Context, repo string) (*RepoInfo, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return nil, err
	}
	resp, err := f.request(ctx, http.MethodGet, "/repos/"+owner+"/"+name, nil, nil)
	if err != nil {
		return nil, err
	}
	data, err := readJSON(resp, "查仓库 "+repo)
	if err != nil {
		return nil, err
	}
	m, ok := data.(map[string]any)
	if !ok {
		return nil, nil
	}
	info := &RepoInfo{DefaultBranch: pyStr(or(m["default_branch"], ""))}
	if info.DefaultBranch != "" {
		sha, err := f.ResolveSHA(ctx, repo, info.DefaultBranch)
		if err != nil {
			return nil, err
		}
		if sha != nil {
			info.DefaultSHA = *sha
		}
	}
	return info, nil
}

// githubComments：合并请求的评论走议题评论接口（见文件头的说明）。
var githubComments = commentAPI{
	list: func(owner, name string, number int64) string {
		return fmt.Sprintf("/repos/%s/%s/issues/%d/comments", owner, name, number)
	},
	patch: func(owner, name string, commentID int64) string {
		return fmt.Sprintf("/repos/%s/%s/issues/comments/%d", owner, name, commentID)
	},
}

func (f *GitHubForge) ListPRComments(ctx context.Context, repo string, number int64) ([]map[string]any, error) {
	return f.listComments(ctx, repo, number, githubComments)
}

// PostPRComment：POST …/issues/{number}/comments，GitHub 回 201。
func (f *GitHubForge) PostPRComment(ctx context.Context, repo string, number int64, body string) (*int64, error) {
	return f.postComment(ctx, repo, number, githubComments, body)
}

// UpdatePRComment：PATCH …/issues/comments/{id}。
func (f *GitHubForge) UpdatePRComment(ctx context.Context, repo string, number, commentID int64, body string) (bool, error) {
	return f.patchComment(ctx, repo, number, commentID, githubComments, body)
}
