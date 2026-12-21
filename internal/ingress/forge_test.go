package ingress

// 托管平台适配器：AtomGit 走 httptest 假平台抓实际请求，LocalForge 用临时目录。

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

// ── 假平台 ────────────────────────────────────────────────

type forgeReq struct {
	method, path, query, auth, accept, ctype string
	body                                     string
	rawpath                                  string // 转义前的地址
}

// fakeForge：按顺序回放给定的响应，并记下每个实际请求。
type fakeForge struct {
	t    *testing.T
	srv  *httptest.Server
	reqs []forgeReq
	next []func(w http.ResponseWriter, r *http.Request)
}

func reply(status int, body string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

func replyJSON(status int, v any) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
}

func newFakeForge(t *testing.T, replies ...func(http.ResponseWriter, *http.Request)) *fakeForge {
	t.Helper()
	f := &fakeForge{t: t, next: replies}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		f.reqs = append(f.reqs, forgeReq{
			method: r.Method, path: r.URL.Path, query: r.URL.RawQuery, rawpath: r.URL.EscapedPath(),
			auth: r.Header.Get("Authorization"), accept: r.Header.Get("Accept"), ctype: r.Header.Get("Content-Type"),
			body: string(raw),
		})
		if len(f.next) == 0 {
			t.Errorf("平台收到多余的请求: %s %s", r.Method, r.URL)
			w.WriteHeader(500)
			return
		}
		f.next[0](w, r)
		f.next = f.next[1:]
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeForge) client(token string) *AtomGitForge {
	forge := NewAtomGitForge(f.srv.URL+"/", token, 10*time.Second)
	f.t.Cleanup(func() { _ = forge.Close() })
	return forge
}

func (f *fakeForge) wantRequests(t *testing.T, want []string) {
	t.Helper()
	got := make([]string, 0, len(f.reqs))
	for _, r := range f.reqs {
		s := r.method + " " + r.path
		if r.query != "" {
			s += "?" + r.query
		}
		got = append(got, s)
	}
	wantEqual(t, "平台收到的请求", strings.Join(got, "\n"), strings.Join(want, "\n"))
}

// n 个变更文件项，凑满一页
func filePage(n int, prefix string) []map[string]any {
	out := make([]map[string]any, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, map[string]any{"filename": fmt.Sprintf("%s%03d.c", prefix, i)})
	}
	return out
}

func TestForgeErrorText(t *testing.T) {
	wantEqual(t, "带状态码", (&ForgeError{503, "发 PR #27 评论"}).Error(), "发 PR #27 评论: HTTP 503")
	wantEqual(t, "没拿到响应", (&ForgeError{0, "GET /x: ConnectError"}).Error(), "GET /x: ConnectError")
	wantEqual(t, "类名", classOf(&ForgeError{0, "x"}), "ForgeError")
	wantEqual(t, "可重试", retryable(&ForgeError{403, "x"}), true)
	wantBool(t, "OSError 可重试", retryable(&OSError{errors.New("x")}), true)
	wantBool(t, "ValueError 可重试", retryable(&ValueError{Msg: "x"}), true)
	wantBool(t, "KeyError 可重试", retryable(&KeyError{"created"}), true)
	wantBool(t, "没预料的错不重试", retryable(&internalError{Kind: "TypeError", Msg: "x"}), false)
}

func TestRepoPartsAndWritePermissions(t *testing.T) {
	owner, name, err := repoParts("ohpcd-demo/hello")
	wantNoError(t, "repo_parts", err)
	wantEqual(t, "owner", owner, "ohpcd-demo")
	wantEqual(t, "name", name, "hello")
	owner, name, err = repoParts("a/b/c") // 多余的斜杠留在 name 里（Python 的 partition 也是）
	wantNoError(t, "repo_parts", err)
	wantEqual(t, "owner", owner, "a")
	wantEqual(t, "name", name, "b/c")
	owner, name, err = repoParts("/hello") // 没有 owner 也放行（Python 的 partition 同样）
	wantNoError(t, "repo_parts", err)
	wantEqual(t, "owner", owner, "")
	wantEqual(t, "name", name, "hello")
	// 斜杠分开的每一小段都要是普通的名字：仓库名会被拼进平台的接口路径，带着 ../ 就可能落到别的仓库的接口上
	for _, bad := range []string{"hello", "", "..", "ohpcd-demo/../hello", "ohpcd-demo/./hello", "ohpcd-demo/hello/",
		"ohpcd-demo/he llo", "ohpcd-demo/hello?ref=x", "ohpcd-demo/#frag", "ohpcd-demo/a//b"} {
		_, _, err := repoParts(bad)
		wantError(t, "repo_parts "+pyRepr(bad), "ForgeError", err)
		wantEqual(t, "文案", err.Error(), "仓库名要写成 owner/name，得到 "+pyRepr(bad))
	}
	for level, want := range map[string]bool{"push": true, "write": true, "ADMIN": true, "Maintain": true, "owner": true, "read": false, "pull": false, "": false} {
		l := level
		got := isWritePermission(&l)
		wantBool(t, "is_write_permission("+pyRepr(level)+")", *got, want)
		wantEqual(t, "write_access_of("+pyRepr(level)+")", writeAccessOf(&l), want)
	}
	wantNilPtr(t, "None = 未知", isWritePermission(nil))
	wantNil(t, "write_access_of(None)", writeAccessOf(nil))
}

// 查用户的写权限时用户名会拼进接口路径：带着路径分隔符、..、查询串或片段的起始符、转义符、空白的用户名
// 不去问平台，直接按「没有写权限」算——问了也是让平台按别的路径、别的参数去查。中文用户名照常去问。
func TestUserPermissionIgnoresUsernamesThatWouldChangeTheRequestPath(t *testing.T) {
	ctx := context.Background()
	f := newFakeForge(t, replyJSON(200, map[string]any{"permission": "write"}),
		replyJSON(200, map[string]any{"permission": "write"}))
	forge := f.client("tok-123")
	for _, name := range []string{"../ohpcd-demo/other", "zhangsan/permission", "..\\ohpcd-demo\\other", "a?x=1", "a#frag",
		"a%2Fb", "a b", "a\tb", "", ".", ".."} {
		got, err := forge.UserPermission(ctx, testRepo, name)
		wantNoError(t, "查权限 "+pyRepr(name), err)
		wantEqual(t, "会改变请求路径的用户名 "+pyRepr(name), got, strp("read"))
	}
	wantEqual(t, "没有为这些用户名打平台接口", len(f.reqs), 0)
	for i, name := range []string{"zhang-san.01", "张三"} {
		got, err := forge.UserPermission(ctx, testRepo, name)
		wantNoError(t, "查权限 "+name, err)
		wantEqual(t, "平台上的用户名照常问 "+name, got, strp("write"))
		wantEqual(t, "请求路径 "+name, f.reqs[i].path,
			"/repos/ohpcd-demo/hello/collaborators/"+name+"/permission")
	}
}

func TestAtomGitRequestShapeAndHeaders(t *testing.T) {
	ctx := context.Background()
	f := newFakeForge(t, replyJSON(200, []any{map[string]any{"name": "ci.yml", "type": "file"}}))
	forge := f.client("tok-123")
	got, err := forge.ListWorkflows(ctx, testRepo, "main", ".github/workflows")
	wantNoError(t, "list_workflows", err)
	wantEqual(t, "结果", got, []string{".github/workflows/ci.yml"})
	f.wantRequests(t, []string{"GET /repos/ohpcd-demo/hello/contents/.github/workflows?ref=main"})
	wantEqual(t, "Accept", f.reqs[0].accept, "application/json")
	wantEqual(t, "Authorization", f.reqs[0].auth, "Bearer tok-123")
	wantEqual(t, "GET 不带 Content-Type", f.reqs[0].ctype, "")

	// 没给令牌就不带 Authorization（公共仓）
	f = newFakeForge(t, reply(404, `{"message": "Not Found"}`))
	forge = f.client("")
	got, err = forge.ListWorkflows(ctx, testRepo, "main", ".github/workflows")
	wantNoError(t, "list_workflows（404 = 没有这个目录）", err)
	wantEqual(t, "404 = 没有这个目录 → 空清单", got, []string{})
	wantEqual(t, "没令牌时的 Authorization", f.reqs[0].auth, "")
}

func TestAtomGitListWorkflows(t *testing.T) {
	ctx := context.Background()
	f := newFakeForge(t, replyJSON(200, []any{
		map[string]any{"name": "release.yml", "type": "file"},
		map[string]any{"name": "ci.YML", "type": "blob"},    // 后缀不分大小写；type 不是 dir 就算文件
		map[string]any{"name": "notes.txt", "type": "file"}, // 不是 workflow
		map[string]any{"name": "sub", "type": "dir"},        // 目录
		map[string]any{"type": "file"},                      // 没名字
		"garbage",                                           // 不是对象
		map[string]any{"name": "z.yaml", "type": "commit"},
	}))
	forge := f.client("")
	got, err := forge.ListWorkflows(ctx, testRepo, "main", "/.github/workflows/")
	wantNoError(t, "list_workflows", err)
	wantEqual(t, "排序后的清单", got, []string{".github/workflows/ci.YML", ".github/workflows/release.yml", ".github/workflows/z.yaml"})
	wantEqual(t, "请求路径原样带着 workflow_dir（两头的斜杠不去，Python 同款）", f.reqs[0].path, "/repos/ohpcd-demo/hello/contents//.github/workflows/")

	// 平台把单个文件当对象回（ref 指向文件本身）：按一项处理
	f = newFakeForge(t, replyJSON(200, map[string]any{"name": "ci.yml", "type": "file"}))
	got, err = f.client("").ListWorkflows(ctx, testRepo, "main", ".github/workflows")
	wantNoError(t, "list_workflows", err)
	wantEqual(t, "单个对象", got, []string{".github/workflows/ci.yml"})

	// 既不是数组也不是对象：空清单
	f = newFakeForge(t, reply(200, `"just a string"`))
	got, err = f.client("").ListWorkflows(ctx, testRepo, "main", ".github/workflows")
	wantNoError(t, "list_workflows", err)
	wantEqual(t, "字符串", got, []string{})

	// 403 / 不是 JSON：ForgeError（交引擎退避）
	f = newFakeForge(t, reply(403, `{"message":"forbidden"}`), reply(200, `<html>`))
	forge = f.client("")
	_, err = forge.ListWorkflows(ctx, testRepo, "main", ".github/workflows")
	wantError(t, "403", "ForgeError", err)
	wantEqual(t, "403 的文案", err.Error(), "列目录 .github/workflows@main: HTTP 403")
	_, err = forge.ListWorkflows(ctx, testRepo, "main", ".github/workflows")
	wantError(t, "不是 JSON", "ForgeError", err)
	wantEqual(t, "不是 JSON 的文案", err.Error(), "列目录 .github/workflows@main: 响应不是 JSON: HTTP 200")
	// ref 截到 12 个字进文案
	f = newFakeForge(t, reply(404, `null`))
	_, err = f.client("").ReadFile(ctx, testRepo, ".github/workflows/ci.yml", strings.Repeat("s", 30))
	wantNoError(t, "404 = 没这个文件", err)
	f = newFakeForge(t, reply(500, `{"message":"boom"}`))
	_, err = f.client("").ReadFile(ctx, testRepo, ".github/workflows/ci.yml", strings.Repeat("s", 30))
	wantError(t, "5xx", "ForgeError", err)
	wantEqual(t, "5xx 的文案", err.Error(), "GET /repos/ohpcd-demo/hello/contents/.github/workflows/ci.yml: HTTP 500")
}

// b64 / fileJSON：contents 接口的返回体（GitHub 风格：base64 + 可能带换行）。
func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func fileJSON(encoding, content string) func(http.ResponseWriter, *http.Request) {
	return replyJSON(200, map[string]any{"type": "file", "encoding": encoding, "content": content})
}

func TestAtomGitReadFile(t *testing.T) {
	ctx := context.Background()
	content := "name: CI\non: push\njobs: {}\n"
	cases := []struct {
		name  string
		reply func(http.ResponseWriter, *http.Request)
		want  string // "-" = nil
		err   string // "" = 不报错
	}{
		{"base64", fileJSON("base64", b64(content)), content, ""},
		{"BASE64 大写", fileJSON("BASE64", b64(content)), content, ""},
		{"base64 带换行（GitHub 风格）", fileJSON("base64", b64(content)+"\n"), content, ""},
		{"没写 encoding：原文", replyJSON(200, map[string]any{"type": "file", "content": content}), content, ""},
		{"encoding 是别的：原文", replyJSON(200, map[string]any{"type": "file", "encoding": "utf-8", "content": content}), content, ""},
		{"目录", replyJSON(200, map[string]any{"type": "dir", "content": "x"}), "-", ""},
		{"404", reply(404, `{"message":"Not Found"}`), "-", ""},
		{"数组", reply(200, `[{"type":"file","content":"x"}]`), "-", ""},
		{"没 content：空串", replyJSON(200, map[string]any{"type": "file"}), "", ""},
		{"base64 正常补位", fileJSON("base64", b64("abcd")), "abcd", ""},
		{"base64 补位错", fileJSON("base64", "YWJ"), "-", "取文件 w: base64 解不开"},
		{"base64 里夹了换行和空格", fileJSON("base64", b64("abcd")[:4]+"\n "+"ZA==\n"), "abcd", ""},
		{"坏 UTF-8 换成 U+FFFD", fileJSON("base64", b64("a\xffb")), "a\uFFFDb", ""},
		{"超时被拒", reply(403, `{}`), "-", "取文件 w@main: HTTP 403"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFakeForge(t, c.reply)
			got, err := f.client("t").ReadFile(ctx, testRepo, "w", "main")
			if c.err != "" {
				wantError(t, "read_file", "ForgeError", err)
				wantEqual(t, "文案", err.Error(), c.err)
				return
			}
			wantNoError(t, "read_file", err)
			if c.want == "-" {
				if got != nil {
					t.Fatalf("要 nil，得到 %q", *got)
				}
				return
			}
			wantEqual(t, "内容", *got, c.want)
		})
	}
	// 超过 256KB：解出来再量，按字节算
	big := strings.Repeat("x", maxFileBytes+1)
	f := newFakeForge(t, fileJSON("base64", b64(big)))
	_, err := f.client("t").ReadFile(ctx, testRepo, "w", "main")
	wantError(t, "太大", "ForgeError", err)
	wantEqual(t, "太大的文案", err.Error(), fmt.Sprintf("取文件 w: 超过 %d 字节", maxFileBytes))
	// 正好 256KB：放行
	f = newFakeForge(t, fileJSON("base64", b64(strings.Repeat("x", maxFileBytes))))
	got, err := f.client("t").ReadFile(ctx, testRepo, "w", "main")
	wantNoError(t, "正好上限", err)
	wantEqual(t, "长度", len(*got), maxFileBytes)
}

func TestAtomGitPullRequestFiles(t *testing.T) {
	ctx := context.Background()
	first := []any{
		map[string]any{"filename": "a.c"},
		map[string]any{"path": "b.c"},
		map[string]any{"file_name": "c.c"},
		map[string]any{"new_path": "d.c"},
		map[string]any{"filename": "a.c", "path": "zzz.c"}, // 去重按第一个命中的字段
		map[string]any{"filename": ""},                     // 空串落空
		map[string]any{"filename": 5},                      // 别的类型按 str()
		"junk",
		map[string]any{},
	}
	for i := len(first); i < 100; i++ { // 凑满一页，逼出第二页
		first = append(first, map[string]any{"filename": fmt.Sprintf("f%03d.c", i)})
	}
	f := newFakeForge(t, replyJSON(200, first), replyJSON(200, []any{map[string]any{"filename": "e.c"}}))
	got, err := f.client("t").PullRequestFiles(ctx, testRepo, 27)
	wantNoError(t, "pull_request_files", err)
	wantEqual(t, "条数", len(got), 97) // 5 + 91 个填充，第二页再来 1 个
	wantEqual(t, "前五个（按字段优先级、去重、非对象跳过）", got[:5], []string{"a.c", "b.c", "c.c", "d.c", "5"})
	wantEqual(t, "第二页的头一个", got[96], "e.c")
	f.wantRequests(t, []string{"GET /repos/ohpcd-demo/hello/pulls/27/files?page=1&per_page=100", "GET /repos/ohpcd-demo/hello/pulls/27/files?page=2&per_page=100"})

	// 满页才翻下一页；最多 5 页
	replies := make([]func(http.ResponseWriter, *http.Request), 0, commentPages)
	for i := 0; i < commentPages; i++ {
		replies = append(replies, replyJSON(200, filePage(100, fmt.Sprintf("p%d-", i+1))))
	}
	f = newFakeForge(t, replies...)
	got, err = f.client("t").PullRequestFiles(ctx, testRepo, 27)
	wantNoError(t, "pull_request_files", err)
	wantEqual(t, "5 页 × 100", len(got), commentPages*100)
	wantEqual(t, "只发 5 次", len(f.reqs), commentPages)

	// 第一页就不是数组：未知（nil）；第二页才不是数组：给已拿到的
	f = newFakeForge(t, reply(404, `null`))
	got, err = f.client("t").PullRequestFiles(ctx, testRepo, 27)
	wantNoError(t, "pull_request_files", err)
	if got != nil {
		t.Fatalf("第一页 404 应当是未知，得到 %v", got)
	}
	f = newFakeForge(t, replyJSON(200, filePage(100, "a-")), replyJSON(200, map[string]any{"message": "oops"}))
	got, err = f.client("t").PullRequestFiles(ctx, testRepo, 27)
	wantNoError(t, "pull_request_files", err)
	wantEqual(t, "第二页坏了给半截", len(got), 100)
	// 仓库名不对：不发请求就报错
	f = newFakeForge(t)
	_, err = f.client("t").PullRequestFiles(ctx, "hello", 27)
	wantError(t, "仓库名", "ForgeError", err)
	wantEqual(t, "没发请求", len(f.reqs), 0)
}

func TestAtomGitUserPermission(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name   string
		reply  func(http.ResponseWriter, *http.Request)
		want   string // "-" = nil
		failed bool
	}{
		{"permission", replyJSON(200, map[string]any{"permission": "Push"}), "push", false},
		{"permission_level", replyJSON(200, map[string]any{"permission_level": "Admin"}), "admin", false},
		{"access_level", replyJSON(200, map[string]any{"access_level": 30}), "30", false},
		{"permission 空串落到下一个", replyJSON(200, map[string]any{"permission": "", "access_level": "Read"}), "read", false},
		{"全空", replyJSON(200, map[string]any{"permission": "", "permission_level": nil}), "-", false},
		{"404 不是协作者", reply(404, `{"message":"Not Found"}`), "read", false},
		{"403", reply(403, `{}`), "-", false},
		{"不是 JSON", reply(200, `<html>`), "-", false},
		{"不是对象", reply(200, `[1]`), "-", false},
		{"429 限流", reply(429, `{}`), "-", true},
		{"500", reply(500, `{}`), "-", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFakeForge(t, c.reply)
			got, err := f.client("t").UserPermission(ctx, testRepo, "zhangsan")
			if c.failed {
				wantError(t, "user_permission", "ForgeError", err)
				return
			}
			wantNoError(t, "user_permission", err)
			if c.want == "-" {
				wantNilPtr(t, "权限", got)
				return
			}
			wantEqual(t, "权限", *got, c.want)
			wantEqual(t, "地址", f.reqs[0].path, "/repos/ohpcd-demo/hello/collaborators/zhangsan/permission")
		})
	}
}

func TestAtomGitResolveSHA(t *testing.T) {
	ctx := context.Background()
	sha := strings.Repeat("a", 40)
	// 已经是提交号：不发请求
	f := newFakeForge(t)
	got, err := f.client("t").ResolveSHA(ctx, testRepo, sha)
	wantNoError(t, "resolve_sha", err)
	wantEqual(t, "原样", *got, sha)
	wantEqual(t, "没发请求", len(f.reqs), 0)
	// 提交接口给了 sha
	f = newFakeForge(t, replyJSON(200, map[string]any{"sha": "c1"}))
	got, err = f.client("t").ResolveSHA(ctx, testRepo, "main")
	wantNoError(t, "resolve_sha", err)
	wantEqual(t, "commits", *got, "c1")
	wantEqual(t, "地址", f.reqs[0].path, "/repos/ohpcd-demo/hello/commits/main")
	// 提交接口没有：退到分支接口
	f = newFakeForge(t, reply(404, `null`), replyJSON(200, map[string]any{"commit": map[string]any{"sha": "b2"}}))
	got, err = f.client("t").ResolveSHA(ctx, testRepo, "feat/x")
	wantNoError(t, "resolve_sha", err)
	wantEqual(t, "branches", *got, "b2")
	f.wantRequests(t, []string{"GET /repos/ohpcd-demo/hello/commits/feat/x", "GET /repos/ohpcd-demo/hello/branches/feat/x"})
	// 两边都没有
	for _, second := range []func(http.ResponseWriter, *http.Request){reply(404, `null`), replyJSON(200, map[string]any{"commit": "not-a-dict"}), replyJSON(200, []any{})} {
		f = newFakeForge(t, replyJSON(200, map[string]any{"message": "no sha"}), second)
		got, err = f.client("t").ResolveSHA(ctx, testRepo, "feat/x")
		wantNoError(t, "resolve_sha", err)
		wantNilPtr(t, "解析不了", got)
	}
	// 第二个请求失败：错误原样出来
	f = newFakeForge(t, reply(404, `null`), reply(503, `x`))
	_, err = f.client("t").ResolveSHA(ctx, testRepo, "feat/x")
	wantError(t, "分支接口 503", "ForgeError", err)
}

func TestAtomGitComments(t *testing.T) {
	ctx := context.Background()
	page := func(prefix string, n int) []any {
		out := make([]any, 0, n)
		for i := 0; i < n; i++ {
			out = append(out, map[string]any{"id": i + 1, "body": fmt.Sprintf("%s%d", prefix, i)})
		}
		return out
	}
	// 列评论：翻页、不是对象的丢掉、不是数组就停
	f := newFakeForge(t, replyJSON(200, append(page("a", 99), "junk")), replyJSON(200, page("b", 3)))
	got, err := f.client("t").ListPRComments(ctx, testRepo, 27)
	wantNoError(t, "list_pr_comments", err)
	wantEqual(t, "条数", len(got), 102)
	wantEqual(t, "第一条", got[0]["body"], "a0")
	wantEqual(t, "最后一条", got[101]["body"], "b2")
	f.wantRequests(t, []string{"GET /repos/ohpcd-demo/hello/pulls/27/comments?page=1&per_page=100", "GET /repos/ohpcd-demo/hello/pulls/27/comments?page=2&per_page=100"})
	f = newFakeForge(t, reply(404, `null`))
	got, err = f.client("t").ListPRComments(ctx, testRepo, 27)
	wantNoError(t, "list_pr_comments（404）", err)
	wantEqual(t, "404 当没有评论", got, []map[string]any{})
	f = newFakeForge(t, replyJSON(200, page("a", 100)), replyJSON(200, map[string]any{"message": "oops"}))
	got, err = f.client("t").ListPRComments(ctx, testRepo, 27)
	wantNoError(t, "list_pr_comments", err)
	wantEqual(t, "第二页不是数组：只给第一页", len(got), 100)

	// 发评论：请求体、令牌、201 / 200 都算成功
	f = newFakeForge(t, replyJSON(201, map[string]any{"id": 55}))
	id, err := f.client("tok").PostPRComment(ctx, testRepo, 27, "正文 <b> & 中文")
	wantNoError(t, "post_pr_comment", err)
	wantNumber(t, "评论 id", id, 55)
	wantEqual(t, "请求体", f.reqs[0].body, `{"body":"正文 <b> & 中文"}`)
	wantEqual(t, "地址", f.reqs[0].method+" "+f.reqs[0].path, "POST /repos/ohpcd-demo/hello/pulls/27/comments")
	wantEqual(t, "Content-Type", f.reqs[0].ctype, "application/json")
	wantEqual(t, "Authorization", f.reqs[0].auth, "Bearer tok")
	for _, c := range []struct {
		name  string
		reply func(http.ResponseWriter, *http.Request)
		want  int64 // -1 = nil
	}{
		{"id 是字符串", replyJSON(200, map[string]any{"id": "12"}), 12},
		{"没 id", replyJSON(200, map[string]any{"ok": true}), -1},
		{"不是 JSON", reply(200, `ok`), -1},
		{"是数组", reply(200, `[1]`), -1},
		{"id 解不成整数", replyJSON(200, map[string]any{"id": "x"}), -1},
	} {
		f := newFakeForge(t, c.reply)
		id, err := f.client("tok").PostPRComment(ctx, testRepo, 27, "x")
		wantNoError(t, "post_pr_comment（"+c.name+"）", err)
		if c.want < 0 {
			wantNilPtr(t, c.name, id)
		} else {
			wantNumber(t, c.name, id, c.want)
		}
	}
	f = newFakeForge(t, reply(403, `{}`), reply(500, `{}`))
	forge := f.client("tok")
	_, err = forge.PostPRComment(ctx, testRepo, 27, "x")
	wantError(t, "403", "ForgeError", err)
	wantEqual(t, "403 文案", err.Error(), "发 PR #27 评论: HTTP 403")
	_, err = forge.PostPRComment(ctx, testRepo, 27, "x")
	wantError(t, "500", "ForgeError", err)
	wantEqual(t, "500 文案", err.Error(), "POST /repos/ohpcd-demo/hello/pulls/27/comments: HTTP 500")

	// 改评论：PATCH …/pulls/comments/{id}，200 / 204 都算成功
	for _, status := range []int{200, 204} {
		f := newFakeForge(t, reply(status, ``))
		ok, err := f.client("tok").UpdatePRComment(ctx, testRepo, 27, 9, "新正文")
		wantNoError(t, "update_pr_comment", err)
		wantBool(t, fmt.Sprintf("%d", status), ok, true)
		wantEqual(t, "请求", f.reqs[0].method+" "+f.reqs[0].path, "PATCH /repos/ohpcd-demo/hello/pulls/comments/9")
		wantEqual(t, "请求体", f.reqs[0].body, `{"body":"新正文"}`)
	}
	f = newFakeForge(t, reply(404, `{}`))
	_, err = f.client("tok").UpdatePRComment(ctx, testRepo, 27, 9, "x")
	wantError(t, "404", "ForgeError", err)
	wantEqual(t, "404 文案", err.Error(), "更新 PR #27 评论 9: HTTP 404")
}

func TestAtomGitPathsAreEscaped(t *testing.T) {
	// 文件名 / 用户名 / 分支名里有空格、中文、#、?：按字符转义后再进地址
	ctx := context.Background()
	// resolve_sha 在提交接口拿到 404 会再问一次分支接口，所以备四个响应
	f := newFakeForge(t, reply(404, `null`), reply(404, `null`), reply(404, `null`), reply(404, `null`))
	forge := f.client("t")
	_, _ = forge.ReadFile(ctx, testRepo, ".github/workflows/my ci.yml", "main")
	_, _ = forge.UserPermission(ctx, testRepo, "张三")
	_, _ = forge.ResolveSHA(ctx, testRepo, "feat/#1?")
	wantEqual(t, "服务端看到的文件路径（已解码）", f.reqs[0].path, "/repos/ohpcd-demo/hello/contents/.github/workflows/my ci.yml")
	wantEqual(t, "查询串", f.reqs[0].query, "ref=main")
	wantEqual(t, "线上的请求行（转义一次）", f.reqs[0].rawpath, "/repos/ohpcd-demo/hello/contents/.github/workflows/my%20ci.yml")
	wantEqual(t, "用户名（线上）", f.reqs[1].rawpath, "/repos/ohpcd-demo/hello/collaborators/%E5%BC%A0%E4%B8%89/permission")
	wantEqual(t, "用户名（解码后）", f.reqs[1].path, "/repos/ohpcd-demo/hello/collaborators/张三/permission")
	wantEqual(t, "分支名里的 # 和 ? 留在路径里", f.reqs[2].rawpath, "/repos/ohpcd-demo/hello/commits/feat/%231%3F")
	wantEqual(t, "没有查询串", f.reqs[2].query, "")
	wantEqual(t, "resolve_sha 一共发了两次", len(f.reqs), 4)
	// 基址带路径前缀：前缀保留
	f = newFakeForge(t, reply(404, `null`))
	forge = NewAtomGitForge(f.srv.URL+"/api/v5", "t", time.Second)
	defer forge.Close()
	_, _ = forge.ListWorkflows(ctx, testRepo, "main", ".github/workflows")
	wantEqual(t, "带前缀的地址", f.reqs[0].path, "/api/v5/repos/ohpcd-demo/hello/contents/.github/workflows")
}

func TestAtomGitTransportFailuresAndStatuses(t *testing.T) {
	ctx := context.Background()
	osDeadline := timeoutErr{}
	cases := []struct {
		name   string
		rt     roundTripFunc
		status int
		what   string
	}{
		{"连不上", func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "dial", Err: errors.New("refused")}
		}, 0, "GET /x: ConnectError"},
		{"建连超时", func(*http.Request) (*http.Response, error) { return nil, &net.OpError{Op: "dial", Err: osDeadline} }, 0, "GET /x: ConnectTimeout"},
		{"等响应超时", func(*http.Request) (*http.Response, error) {
			return nil, &net.DNSError{Err: "i/o timeout", IsTimeout: true}
		}, 0, "GET /x: ReadTimeout"},
		{"读响应失败", func(*http.Request) (*http.Response, error) { return nil, errors.New("reset") }, 0, "GET /x: ConnectError"},
		{"TLS 之类建连阶段的其它错", func(*http.Request) (*http.Response, error) { return nil, errors.New("x509") }, 0, "GET /x: ConnectError"},
		{"429", func(*http.Request) (*http.Response, error) { return jsonResponse(429, `{}`, nil), nil }, 429, "GET /x"},
		{"500", func(*http.Request) (*http.Response, error) { return jsonResponse(500, `{}`, nil), nil }, 500, "GET /x"},
		{"503", func(*http.Request) (*http.Response, error) { return jsonResponse(503, `<html>`, nil), nil }, 503, "GET /x"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			forge := NewAtomGitForge("http://forge.invalid", "t", time.Second)
			defer forge.Close()
			forge.client.Transport = c.rt
			resp, err := forge.request(ctx, "GET", "/x", nil, nil)
			wantError(t, "request", "ForgeError", err)
			fe := err.(*ForgeError)
			wantEqual(t, "status", fe.Status, c.status)
			wantEqual(t, "what", fe.What, c.what)
			if resp != nil {
				t.Fatal("出错了不该把响应交回去")
			}
		})
	}
	// 被取消：类名 Canceled
	forge := NewAtomGitForge("http://forge.invalid", "t", time.Second)
	defer forge.Close()
	forge.client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, context.Canceled })
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := forge.request(cctx, "GET", "/x", nil, nil)
	wantError(t, "request", "ForgeError", err)
	wantEqual(t, "what", err.(*ForgeError).What, "GET /x: Canceled")
	// 基址坏了：拼不出地址也算 ForgeError(0)
	bad := NewAtomGitForge("http://[::1", "t", time.Second)
	defer bad.Close()
	_, err = bad.request(ctx, "GET", "/x", nil, nil)
	wantError(t, "request", "ForgeError", err)
	wantEqual(t, "status", err.(*ForgeError).Status, 0)
}

func TestAtomGitRedirectsAreNotFollowed(t *testing.T) {
	ctx := context.Background()
	other := newFakeForge(t)
	f := newFakeForge(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", other.srv.URL+"/steal")
		w.WriteHeader(302)
	})
	_, err := f.client("secret").ListWorkflows(ctx, testRepo, "main", ".github/workflows")
	wantError(t, "list_workflows", "ForgeError", err)
	wantEqual(t, "3xx 当没拿到能用的响应", err.Error(), "列目录 .github/workflows@main: 响应不是 JSON: HTTP 302")
	wantEqual(t, "没跟着跳走", len(other.reqs), 0)
}

func TestReadJSONGuards(t *testing.T) {
	// 超过读取上限：不算成功，报「响应过大」
	huge := &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(make([]byte, forgeBodyRead)))}
	_, err := readJSON(huge, "x")
	wantError(t, "readJSON", "ForgeError", err)
	wantEqual(t, "文案", err.Error(), "x: 响应过大: HTTP 200")
	// 404 → (nil, nil)，响应体已关
	closed := false
	resp := &http.Response{StatusCode: 404, Header: http.Header{}, Body: trackedBody{strings.NewReader("{\"message\":\"Not Found\"}"), &closed}}
	v, err := readJSON(resp, "x")
	wantNoError(t, "readJSON", err)
	wantNil(t, "404", v)
	wantBool(t, "响应体已关", closed, true)
	// 读到一半断了：ForgeError(0)
	resp = &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(errReader{errors.New("boom")})}
	_, err = readJSON(resp, "x")
	wantError(t, "readJSON", "ForgeError", err)
	wantEqual(t, "status", err.(*ForgeError).Status, 0)
}

// trackedBody：记住自己有没有被关。
type trackedBody struct {
	io.Reader
	closed *bool
}

func (b trackedBody) Close() error { *b.closed = true; return nil }

type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }
func (r errReader) Close() error             { return nil }

// ── 本地目录 ──────────────────────────────────────────────

func localRepo(t *testing.T) (root string, forge *LocalForge) {
	t.Helper()
	root = t.TempDir()
	forge = NewLocalForge(root, map[string]bool{"zhangsan": true})
	return root, forge
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	wantNoError(t, "建目录 "+filepath.Dir(path), os.MkdirAll(filepath.Dir(path), 0o755))
	wantNoError(t, "写 "+path, os.WriteFile(path, []byte(content), 0o644))
}

func TestLocalRepoDirGuards(t *testing.T) {
	root, forge := localRepo(t)
	ctx := context.Background()
	for _, bad := range []string{"../escape", "a/../../escape", "./.."} {
		_, err := forge.ListWorkflows(ctx, bad, "main", ".github/workflows")
		wantError(t, "repo = "+bad, "ForgeError", err)
		wantEqual(t, "文案", err.Error(), "仓库路径越界: "+bad)
	}
	for _, bad := range []string{"hello", "..", ""} {
		_, err := forge.ListWorkflows(ctx, bad, "main", ".github/workflows")
		wantError(t, "仓库名 "+pyRepr(bad), "ForgeError", err)
		wantEqual(t, "仓库名文案", err.Error(), "仓库名要写成 owner/name，得到 "+pyRepr(bad))
	}
	// 越界的反面：正常的 owner/name 能读，owner 自己目录下的东西不算它的 workflow
	writeFile(t, filepath.Join(root, "a", "b", ".github", "workflows", "ci.yml"), "x")
	writeFile(t, filepath.Join(root, "a", ".github", "workflows", "ci.yml"), "y")
	got, err := forge.ListWorkflows(ctx, "a/b", "main", ".github/workflows")
	wantNoError(t, "repo = a/b", err)
	wantEqual(t, "repo = a/b", got, []string{".github/workflows/ci.yml"})
}

func TestLocalWorkflowsAndFiles(t *testing.T) {
	root, forge := localRepo(t)
	ctx := context.Background()
	wf := filepath.Join(root, "ohpcd-demo", "hello", ".github", "workflows")
	writeFile(t, filepath.Join(wf, "release.yml"), "name: release\n")
	writeFile(t, filepath.Join(wf, "ci.yaml"), "name: ci\n")
	writeFile(t, filepath.Join(wf, "notes.txt"), "not a workflow")
	writeFile(t, filepath.Join(wf, "README"), "no suffix")
	writeFile(t, filepath.Join(wf, "Upper.YML"), "name: upper\n")
	writeFile(t, filepath.Join(wf, "sub", "nested.yml"), "ignored") // 子目录里的不算
	got, err := forge.ListWorkflows(ctx, "ohpcd-demo/hello", "main", "/.github/workflows/")
	wantNoError(t, "list_workflows", err)
	wantEqual(t, "清单（排序、不分大小写、子目录不算）", got, []string{".github/workflows/Upper.YML", ".github/workflows/ci.yaml", ".github/workflows/release.yml"})
	got, err = forge.ListWorkflows(ctx, "ohpcd-demo/hello", "main", ".github/nope")
	wantNoError(t, "目录不存在", err)
	wantEqual(t, "目录不存在 = 空", got, []string{})

	content, err := forge.ReadFile(ctx, "ohpcd-demo/hello", ".github/workflows/ci.yaml", "whatever")
	wantNoError(t, "read_file", err)
	wantEqual(t, "内容", *content, "name: ci\n")
	for path, what := range map[string]string{".github/workflows/nope.yml": "不存在", ".github/workflows": "是目录", ".github/workflows/notes.txt": "不是 workflow 也能读"} {
		content, err = forge.ReadFile(ctx, "ohpcd-demo/hello", path, "x")
		wantNoError(t, what, err)
		switch what {
		case "不是 workflow 也能读":
			wantEqual(t, what, *content, "not a workflow")
		default:
			wantNilPtr(t, what, content)
		}
	}
	big := filepath.Join(root, "ohpcd-demo", "hello", "big.yml")
	wantNoError(t, "写大文件", os.WriteFile(big, bytes.Repeat([]byte("x"), maxFileBytes+1), 0o644))
	_, err = forge.ReadFile(ctx, "ohpcd-demo/hello", "big.yml", "x")
	wantError(t, "太大", "ForgeError", err)
	wantEqual(t, "太大的文案", err.Error(), fmt.Sprintf("取文件 big.yml: 超过 %d 字节", maxFileBytes))
	// 坏 UTF-8 换成 U+FFFD
	raw := filepath.Join(root, "ohpcd-demo", "hello", "raw.yml")
	wantNoError(t, "写坏字节", os.WriteFile(raw, []byte("a\xffb"), 0o644))
	content, err = forge.ReadFile(ctx, "ohpcd-demo/hello", "raw.yml", "x")
	wantNoError(t, "坏 UTF-8", err)
	wantEqual(t, "坏字节被替换", *content, "a\uFFFDb")
	// 越界读：同样的护栏
	_, err = forge.ReadFile(ctx, "../../etc", "passwd", "x")
	wantError(t, "越界", "ForgeError", err)
	// 其余三件：本地目录给不了 / 按名单给 / 稳定的假提交号
	files, err := forge.PullRequestFiles(ctx, "ohpcd-demo/hello", 27)
	wantNoError(t, "pull_request_files", err)
	if files != nil {
		t.Fatalf("本地目录不知道变更文件 = %v（要 None）", files)
	}
	level, err := forge.UserPermission(ctx, "ohpcd-demo/hello", "zhangsan")
	wantNoError(t, "user_permission", err)
	wantEqual(t, "在名单里", *level, "push")
	level, err = forge.UserPermission(ctx, "ohpcd-demo/hello", "lisi")
	wantNoError(t, "user_permission", err)
	wantEqual(t, "不在名单里", *level, "read")
	sha, err := forge.ResolveSHA(ctx, "ohpcd-demo/hello", "main")
	wantNoError(t, "resolve_sha", err)
	sum := sha1.Sum([]byte("main"))
	wantEqual(t, "分支名的假提交号 = sha1(分支名)", *sha, hex.EncodeToString(sum[:]))
	full := strings.Repeat("0123456789abcdef0123456789abcdef01234567", 1)
	sha, err = forge.ResolveSHA(ctx, "ohpcd-demo/hello", full)
	wantNoError(t, "resolve_sha", err)
	wantEqual(t, "已经是提交号", *sha, full)
}

// ── 本地目录：仓库目录按不分大小写回退 ──────────────────────────

// skipUnlessCaseSensitive：这台机器的文件系统分不分大小写。不分大小写的（Windows、macOS）造不出「只差大小写」
// 的两个目录，真目录的那几条断言只在 Linux 上跑（部署环境里的交叉测试里真跑）；换成固定清单的那几条处处都跑。
func skipUnlessCaseSensitive(t *testing.T, root string) {
	t.Helper()
	wantNoError(t, "建探针目录", os.MkdirAll(filepath.Join(root, "CaseProbe"), 0o755))
	if isDir(filepath.Join(root, "caseprobe")) {
		t.Skip("这台机器的文件系统不分大小写，造不出只差大小写的两个目录；交叉测试（Linux）里真跑")
	}
}

func TestLocalRepoDirFallsBackToCaseInsensitiveNames(t *testing.T) {
	root, forge := localRepo(t)
	ctx := context.Background()
	// 目录是 OpenHarmonyPCDeveloper/ohpcd-webhook-runner-test，控制面回调时传的是小写。
	// 三个仓库的 owner 各不相同（同一层有两个只差大小写的目录是另一条测试的事）
	writeFile(t, filepath.Join(root, "OpenHarmonyPCDeveloper", "ohpcd-webhook-runner-test", ".github", "workflows", "ci.yml"), "name: ci\n")
	// 只差 repo 的大小写 / 只差 owner 的大小写，各留一个
	writeFile(t, filepath.Join(root, "ohpcd-demo", "Hello", ".github", "workflows", "ci.yml"), "name: ci\n")
	writeFile(t, filepath.Join(root, "ZhangSan-Dev", "world", ".github", "workflows", "ci.yml"), "name: ci\n")
	for _, repo := range []string{
		"openharmonypcdeveloper/ohpcd-webhook-runner-test", // 两段都换成小写
		"OpenHarmonyPCDeveloper/OHPCD-WEBHOOK-RUNNER-TEST", // 只差 repo
		"OPENHARMONYPCDEVELOPER/ohpcd-webhook-runner-test", // 只差 owner
		"ohpcd-demo/HELLO",
		"OHPCD-DEMO/hello",
		"zhangsan-dev/world", // owner 换了写法，repo 原样
	} {
		got, err := forge.ListWorkflows(ctx, repo, "main", ".github/workflows")
		wantNoError(t, "list_workflows repo = "+repo, err)
		wantEqual(t, "list_workflows repo = "+repo, got, []string{".github/workflows/ci.yml"})
		content, err := forge.ReadFile(ctx, repo, ".github/workflows/ci.yml", "x")
		wantNoError(t, "read_file repo = "+repo, err)
		if content == nil {
			t.Fatalf("read_file repo = %s：没读到", repo)
		}
		wantEqual(t, "read_file repo = "+repo, *content, "name: ci\n")
		info, err := forge.RepoLookup(ctx, repo)
		wantNoError(t, "repo_lookup repo = "+repo, err)
		if info == nil {
			t.Fatalf("repo_lookup repo = %s：说仓库不存在", repo)
		}
	}
	// 哪一种写法都对不上的仓库：还是不存在
	got, err := forge.ListWorkflows(ctx, "ohpcd-demo/nope", "main", ".github/workflows")
	wantNoError(t, "list_workflows 不存在的仓库", err)
	wantEqual(t, "list_workflows 不存在的仓库", got, []string{})
	content, err := forge.ReadFile(ctx, "openharmonypcdeveloper/ghost", ".github/workflows/ci.yml", "x")
	wantNoError(t, "read_file 不存在的仓库", err)
	wantNilPtr(t, "read_file 不存在的仓库", content)
	info, err := forge.RepoLookup(ctx, "nope/nope")
	wantNoError(t, "repo_lookup 不存在的仓库", err)
	wantNilPtr(t, "repo_lookup 不存在的仓库", info)
	// 原样的目录在时清单里是什么都不要紧（见下一条）；这里把清单拿掉，确认精确匹配不靠它
	forge.subdirs = func(string) ([]string, error) { return nil, errors.New("清单拿掉了") }
	got, err = forge.ListWorkflows(ctx, "OpenHarmonyPCDeveloper/ohpcd-webhook-runner-test", "main", ".github/workflows")
	wantNoError(t, "原样写法不看清单", err)
	wantEqual(t, "原样写法不看清单", got, []string{".github/workflows/ci.yml"})
}

func TestLocalRepoDirPrefersTheExactDirectory(t *testing.T) {
	root, forge := localRepo(t)
	ctx := context.Background()
	writeFile(t, filepath.Join(root, "ohpcd-demo", "hello", ".github", "workflows", "ci.yml"), "name: exact\n")
	// 清单换成「另有只差大小写的目录」：原样的目录在，就用它，不去看清单
	calls := 0
	forge.subdirs = func(dir string) ([]string, error) {
		calls++
		return []string{"ohpcd-demo", "OHPCD-DEMO", "hello", "Hello"}, nil
	}
	dir, err := forge.repoDir("ohpcd-demo/hello")
	wantNoError(t, "repo_dir", err)
	wantEqual(t, "原样的目录", dir, resolvePath(filepath.Join(root, "ohpcd-demo", "hello")))
	wantNumber(t, "原样的目录在就不去看清单", calls, 0)
	got, err := forge.ListWorkflows(ctx, "ohpcd-demo/hello", "main", ".github/workflows")
	wantNoError(t, "list_workflows", err)
	wantEqual(t, "list_workflows", got, []string{".github/workflows/ci.yml"})
	// 真目录：两个只差大小写的仓库目录都在，原样的写法读的还是原样那个
	skipUnlessCaseSensitive(t, root)
	writeFile(t, filepath.Join(root, "OHPCD-DEMO", "HELLO", ".github", "workflows", "ci.yml"), "name: variant\n")
	forge.subdirs = realSubdirs
	content, err := forge.ReadFile(ctx, "ohpcd-demo/hello", ".github/workflows/ci.yml", "x")
	wantNoError(t, "两个都在时原样写法", err)
	if content == nil {
		t.Fatal("两个都在时原样写法：没读到")
	}
	wantEqual(t, "两个都在时原样写法读的是原样那个", *content, "name: exact\n")
}

func TestLocalRepoDirRefusesAmbiguousCaseVariants(t *testing.T) {
	root, forge := localRepo(t)
	ctx := context.Background()
	base := resolvePath(root)
	owner := filepath.Join(base, "ohpcd-demo")
	// 清单换成固定的：Windows 上造不出这样的目录，回退的判断逻辑却处处要跑到
	cases := []struct {
		name    string
		repo    string
		listing map[string][]string
		hit     string // 回退找到的目录；空 = 没找到
	}{
		{"恰好一个", "ohpcd-demo/Ghost",
			map[string][]string{base: {"ohpcd-demo", "other"}, owner: {"ghost"}},
			filepath.Join(owner, "ghost")},
		{"owner 有两个", "ohpcd-demo/Ghost",
			map[string][]string{base: {"ohpcd-demo", "OHPCD-DEMO"}, owner: {"ghost"}},
			""},
		{"repo 有两个", "ohpcd-demo/Ghost",
			map[string][]string{base: {"ohpcd-demo"}, owner: {"ghost", "GHOST"}},
			""},
		{"owner 有一个、repo 不在它里面", "ohpcd-demo/Ghost",
			map[string][]string{base: {"ohpcd-demo"}, owner: {}},
			""},
		{"没有同名的", "ohpcd-demo/Ghost", map[string][]string{base: {"other"}}, ""},
	}
	for _, c := range cases {
		forge.subdirs = func(dir string) ([]string, error) {
			if names, ok := c.listing[dir]; ok {
				return names, nil
			}
			return nil, nil
		}
		dir, err := forge.repoDir(c.repo)
		wantNoError(t, c.name, err)
		want := c.hit
		if want == "" {
			want = resolvePath(filepath.Join(root, "ohpcd-demo", "Ghost")) // 没找到：还是请求里原样的路径
		}
		wantEqual(t, c.name, dir, want)
		if c.hit != "" {
			continue
		}
		info, err := forge.RepoLookup(ctx, c.repo)
		wantNoError(t, c.name+"：repo_lookup", err)
		wantNilPtr(t, c.name+"：repo_lookup", info)
		got, err := forge.ListWorkflows(ctx, c.repo, "main", ".github/workflows")
		wantNoError(t, c.name+"：list_workflows", err)
		wantEqual(t, c.name+"：list_workflows", got, []string{})
	}
	// 说不准是哪个 = 仓库不存在：接口上回 404
	rt, h := newTruthServer(t)
	h.local.subdirs = func(dir string) ([]string, error) {
		if dir == resolvePath(h.cfg.LocalRoot) {
			return []string{"ohpcd-demo", "OHPCD-DEMO"}, nil
		}
		return realSubdirs(dir)
	}
	wantBody(t, "owner 有两个", apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/Ghost", adminHeader, nil),
		http.StatusNotFound, `{"detail":"repo not found"}`)
	h.local.subdirs = realSubdirs

	// 真目录（要文件系统分大小写）：原样的目录照常能读；轮到回退才发现在两个里说不准是哪个
	skipUnlessCaseSensitive(t, h.cfg.LocalRoot)
	writeRepoFile(t, h, "OHPCD-DEMO/hello/.github/workflows/ci.yml", []byte("name: variant\n"))
	wantBody(t, "原样的目录", apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/hello", adminHeader, nil),
		http.StatusOK, `{"repo":"ohpcd-demo/hello","ref":"","head_sha":null,"items":[`+
			`{"path":".github/workflows/ci.yml","content":`+jsonQuote(t, readRepoFile(t, h, "ohpcd-demo/hello/.github/workflows/ci.yml"))+`},`+
			`{"path":".github/workflows/release.yml","content":`+jsonQuote(t, readRepoFile(t, h, "ohpcd-demo/hello/.github/workflows/release.yml"))+`}]}`)
	wantBody(t, "owner 有两个", apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=Ohpcd-Demo/hello", adminHeader, nil),
		http.StatusNotFound, `{"detail":"repo not found"}`)
	wantBody(t, "dispatch 同一个函数", apiCall(t, rt, http.MethodPost, "/v1/dispatch", jsonHeader,
		jsonBytes(t, newOD("repo", "Ohpcd-Demo/hello", "ref", "main"))), http.StatusBadRequest,
		`{"detail":"'main' 上没有可用的 workflow"}`)
	// repo 这一层有两个、owner 没有别的写法：轮到回退照样说不准；原样的写法不受影响
	writeRepoFile(t, h, "solo-demo/hello/.github/workflows/ci.yml", []byte("name: exact\n"))
	writeRepoFile(t, h, "solo-demo/Hello/.github/workflows/ci.yml", []byte("name: variant\n"))
	wantBody(t, "repo 有两个", apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=solo-demo/HELLO", adminHeader, nil),
		http.StatusNotFound, `{"detail":"repo not found"}`)
	wantBody(t, "原样的目录（repo 有两个时）", apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=solo-demo/hello", adminHeader, nil),
		http.StatusOK, `{"repo":"solo-demo/hello","ref":"","head_sha":null,"items":[`+
			`{"path":".github/workflows/ci.yml","content":"name: exact\n"}]}`)
}

// readRepoFile：本地仓库根目录下某个仓库里的一份文件（测试放进去的，读回来拼应答原文）。
func readRepoFile(t *testing.T, h *harness, rel string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(h.cfg.LocalRoot, filepath.FromSlash(rel)))
	if err != nil {
		t.Fatalf("读 %s: %v", rel, err)
	}
	return string(raw)
}

func TestLocalRepoDirFallbackOnACaseSensitiveDisk(t *testing.T) {
	root, forge := localRepo(t)
	ctx := context.Background()
	skipUnlessCaseSensitive(t, root)
	real := filepath.Join(root, "OpenHarmonyPCDeveloper", "ohpcd-webhook-runner-test")
	writeFile(t, filepath.Join(real, ".github", "workflows", "ci.yml"), "name: ci\n")
	writeFile(t, filepath.Join(root, "ohpcd-demo", "Hello", ".github", "workflows", "ci.yml"), "name: x\n")
	// 回退给出的是磁盘上实际的目录，不是请求里的写法
	dir, err := forge.repoDir("openharmonypcdeveloper/ohpcd-webhook-runner-test")
	wantNoError(t, "repo_dir 两段都换写法", err)
	wantEqual(t, "repo_dir 两段都换写法", dir, resolvePath(real))
	dir, err = forge.repoDir("OpenHarmonyPCDeveloper/OHPCD-WEBHOOK-RUNNER-TEST")
	wantNoError(t, "repo_dir 只差 repo", err)
	wantEqual(t, "repo_dir 只差 repo", dir, resolvePath(real))
	// 三段的写法（group/subgroup/repo 那样）不是 owner/name 两段普通目录名：不回退，按原样的路径找，找不到就是没有
	const three = "openharmonypcdeveloper/ohpcd-webhook-runner-test/extra"
	got, err := forge.ListWorkflows(ctx, three, "main", ".github/workflows")
	wantNoError(t, "repo = "+three, err)
	wantEqual(t, "repo = "+three+" 不回退", got, []string{})
	// owner 是 . 的写法不是普通目录名：安全审查之后加的检查（repoParts），与其它入口同一个说法——报错，也不回退
	const dotted = "./openharmonypcdeveloper/ohpcd-webhook-runner-test"
	_, err = forge.ListWorkflows(ctx, dotted, "main", ".github/workflows")
	wantError(t, "owner 是 .", "ForgeError", err)
	wantEqual(t, "owner 是 . 的文案", err.Error(), "仓库名要写成 owner/name，得到 "+pyRepr(dotted))
	if dir, err := forge.repoDir(dotted); err == nil {
		t.Fatalf("owner 是 . 的写法不回退，却给出了目录 %s", dir)
	}
	// 仓库目录是指向根目录外面的符号链接：原样的写法照旧报越界，回退碰上了也不放行
	outside := t.TempDir()
	writeFile(t, filepath.Join(outside, "repo", ".github", "workflows", "ci.yml"), "name: outside\n")
	wantNoError(t, "建符号链接所在的目录", os.MkdirAll(filepath.Join(root, "linked"), 0o755))
	wantNoError(t, "建符号链接", os.Symlink(filepath.Join(outside, "repo"), filepath.Join(root, "linked", "repo")))
	_, err = forge.ListWorkflows(ctx, "linked/repo", "main", ".github/workflows")
	wantError(t, "符号链接指到外面：原样写法", "ForgeError", err)
	wantEqual(t, "符号链接指到外面：原样写法的文案", err.Error(), "仓库路径越界: linked/repo")
	info, err := forge.RepoLookup(ctx, "LINKED/REPO")
	wantNoError(t, "符号链接指到外面：回退", err)
	wantNilPtr(t, "符号链接指到外面：回退", info)
}

func TestLocalComments(t *testing.T) {
	root, forge := localRepo(t)
	ctx := context.Background()
	log := filepath.Join(root, "_comments.jsonl")
	got, err := forge.ListPRComments(ctx, "a/b", 27)
	wantNoError(t, "还没发过评论", err)
	wantEqual(t, "空", got, []map[string]any{})

	id, err := forge.PostPRComment(ctx, "a/b", 27, "排队 😀 <!-- CI-BOT:x -->")
	wantNoError(t, "post", err)
	wantNumber(t, "第一条 id", id, 1)
	raw, err := os.ReadFile(log)
	wantNoError(t, "读日志", err)
	// 一行一个 JSON、UTF-8 原样、以换行结尾；字段顺序与 Python 一致
	line := strings.TrimSuffix(string(raw), "\n")
	wantBool(t, "只有一行", !strings.Contains(line, "\n"), true)
	prefix := `{"op":"post","repo":"a/b","number":27,"id":1,"body":"排队 😀 <!-- CI-BOT:x -->","at":`
	wantContains(t, "日志行", line, prefix)
	var rec map[string]any
	wantNoError(t, "解日志行", json.Unmarshal(raw, &rec))
	keys := make([]string, 0, len(rec))
	for k := range rec {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	wantEqual(t, "字段", strings.Join(keys, ","), "at,body,id,number,op,repo")
	at, err := pyInt(rec["at"])
	wantNoError(t, "at", err)
	wantBool(t, "at 是秒级时间戳", at > time.Now().Unix()-60, true)

	id2, err := forge.PostPRComment(ctx, "a/b", 27, "第二条")
	wantNoError(t, "post", err)
	wantNumber(t, "第二条 id", id2, 2)
	wantNoError(t, "post 别的 PR", discard(forge.PostPRComment(ctx, "a/b", 28, "别的 PR")))
	wantNoError(t, "patch", discard(forge.UpdatePRComment(ctx, "a/b", 27, 1, "改了")))
	wantNoError(t, "patch 不存在的 id 也不报错", discard(forge.UpdatePRComment(ctx, "a/b", 27, 99, "没人要")))
	got, err = forge.ListPRComments(ctx, "a/b", 27)
	wantNoError(t, "list", err)
	wantEqual(t, "重放出来的当前状态", string(jsonBytes(t, got)), `[{"body":"改了","id":1},{"body":"第二条","id":2}]`)
	got, err = forge.ListPRComments(ctx, "a/b", 28)
	wantNoError(t, "list", err)
	wantEqual(t, "别的 PR 只看自己的", string(jsonBytes(t, got)), `[{"body":"别的 PR","id":3}]`)
	got, err = forge.ListPRComments(ctx, "c/d", 27)
	wantNoError(t, "list", err)
	wantEqual(t, "别的仓库", got, []map[string]any{})

	// 手工写进日志的事件同样算数：id 取已有最大值 + 1；补丁只对已 post 的 id 生效；
	// 编号不是整数的、没 id 的、空行一律跳过
	fh, err := os.OpenFile(log, os.O_APPEND|os.O_WRONLY, 0o644)
	wantNoError(t, "追加", err)
	_, err = io.WriteString(fh, "\n   \n"+
		`{"op":"post","repo":"a/b","number":27,"id":40,"body":"手工"}`+"\n"+
		`{"op":"patch","repo":"a/b","number":27,"id":40,"body":"手工改"}`+"\n"+
		`{"op":"patch","repo":"a/b","number":27,"id":41,"body":"没人要"}`+"\n"+
		`{"op":"post","repo":"a/b","number":"27","id":50,"body":"编号是字符串"}`+"\n"+
		`{"op":"post","repo":"a/b","number":27,"body":"没 id"}`+"\n")
	wantNoError(t, "写", err)
	wantNoError(t, "关", fh.Close())
	got, err = forge.ListPRComments(ctx, "a/b", 27)
	wantNoError(t, "list", err)
	wantEqual(t, "重放", string(jsonBytes(t, got)), `[{"body":"改了","id":1},{"body":"第二条","id":2},{"body":"手工改","id":40}]`)
	id3, err := forge.PostPRComment(ctx, "a/b", 27, "再来")
	wantNoError(t, "post", err)
	wantNumber(t, "接在全部事件里最大的 id 后面（含补丁事件、不分仓库和 PR）", id3, 100)
	// 同一个 id 再 post 一条：位置不变、内容换成新的（手工往日志里补一条）
	fh, err = os.OpenFile(log, os.O_APPEND|os.O_WRONLY, 0o644)
	wantNoError(t, "追加", err)
	_, err = io.WriteString(fh, `{"op":"post","repo":"a/b","number":27,"id":1,"body":"重发"}`+"\n")
	wantNoError(t, "写", err)
	wantNoError(t, "关", fh.Close())
	got, err = forge.ListPRComments(ctx, "a/b", 27)
	wantNoError(t, "list", err)
	wantEqual(t, "重发不挪位置", string(jsonBytes(t, got)),
		`[{"body":"重发","id":1},{"body":"第二条","id":2},{"body":"手工改","id":40},{"body":"再来","id":100}]`)

	// 坏行：ValueError（这一条投递失败、不重试）
	for _, bad := range []string{`{not json}`, `[1,2]`} {
		wantNoError(t, "写坏行", os.WriteFile(log, []byte(bad+"\n"), 0o644))
		_, err = forge.ListPRComments(ctx, "a/b", 27)
		wantError(t, "坏行 "+bad, "ValueError", err)
		_, err = forge.PostPRComment(ctx, "a/b", 27, "x")
		wantError(t, "坏行时也发不了 "+bad, "ValueError", err)
	}
	wantNoError(t, "写回好的", os.WriteFile(log, []byte("{\"op\":\"post\",\"repo\":\"a/b\",\"number\":27,\"id\":7,\"body\":\"ok\"}\n"), 0o644))
	got, err = forge.ListPRComments(ctx, "a/b", 27)
	wantNoError(t, "list", err)
	wantEqual(t, "恢复", string(jsonBytes(t, got)), `[{"body":"ok","id":7}]`)
}

func discard(_ any, err error) error { return err }

func TestDecodeBase64LikePython(t *testing.T) {
	// 照 CPython base64.b64decode 的缺省模式（不是 strict）：
	// 字母表和 = 以外的字符直接丢掉（换行、空格都算）；非 ASCII 报错；
	// 数据字符 4 个一组；= 只计数不占位——给当前这组凑够补位就收尾，后面的内容全丢；
	// 结尾只剩 1 个数据字符、或补位不够，都报错。
	// 下面每一条的期望值都是拿 Python 实跑出来的。
	for _, c := range []struct{ in, want string }{
		{"YWJj", "abc"},
		{"YWJj\n", "abc"},
		{"YW Jj", "abc"},
		{"YWJjZA==", "abcd"},
		{"", ""},
		{"!!!!", ""},
		{"-_", ""},
		{"=YWJj", "abc"},
		{"YWJj=", "abc"},
		{"YWJj==", "abc"},
		{"YWJj====", "abc"},
		{"YWJjZA===", "abcd"},
		{"YWJjZA==x", "abcd"},
		{"YWJj\nZA==", "abcd"},
		{"YQ==YQ==", "a"},
		{"=YQ==", "a"},
		{"YWJjZA==YWJj", "abcd"},
		{"YQ===YQ==", "a"},
		{"AAAA=", "\x00\x00\x00"},
		{"AAAA==", "\x00\x00\x00"},
		{"AAAA==YWJj", "\x00\x00\x00abc"},
		{"AA==AAAA", "\x00"},
		{"==", ""},
		{"=", ""},
		{"YW=Jj", "abc"},
		{"Y=WJj", "abc"},
		{"AA=A=", "\x00\x00"},
		{"AAAx=", "\x00\x001"},
		{"AAAx==", "\x00\x001"},
		{"YW=Jj====", "abc"},
		{"YWJj=====", "abc"},
		{"YQ=YQ", "a\x06\x10"},
		{"YQ=xY", "a\x0cX"},
		{"YQ=YQ==", "a\x06\x10"},
		{"YW=Jj=YQ==", "abca"},
		{"AAAA=YQ==", "\x00\x00\x00a"},
		{"YQ=x=", "a\x0c"},
		{"Y=YQ=", "a\x84"},
		{"YxQ==", "c\x14"},
	} {
		got, err := decodeBase64(c.in)
		wantNoError(t, "decodeBase64("+pyRepr(c.in)+")", err)
		wantEqual(t, "decodeBase64("+pyRepr(c.in)+")", string(got), c.want)
	}
	for _, bad := range []string{"YWJjZA", "YWJjZG", "YW", "YWJ", "YQ", "AB", "ABC", "A===", "Y===", "Y", "YWJjZ", "YQ=", "AA=A", "YQ=xYQ==", "YWJjZA=", "YWJjZA=x", "YWJjZ=A", "YQ=xYQ", "YQ=xYQ=x", "=YQ", "AAAA=YQ=", "AAAA=YQ", "AAAYQ==", "中文é", "é", "Yé=="} {
		if got, err := decodeBase64(bad); err == nil {
			t.Fatalf("decodeBase64(%s) 该报错，得到 %q", pyRepr(bad), got)
		}
	}
}
