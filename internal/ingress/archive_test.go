package ingress

// 按提交取源码包（archive.go）：HTTP 入口的拒绝与成功路径、本地目录模式打出来的归档、AtomGit 模式的取回 /
// 缓存 / 合并请求的头提交在哪个仓库，以及三个配置键。AtomGit 模式的用例全部用本机临时 git 仓库 + file:// 地址，
// 平台是 httptest 的假平台，不碰外网。

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

// 一个完整的提交号（路由测试里用；本地目录模式不看它是不是真提交）。
const archiveSHA = "5e48f84ad26bbd4f71e6d0e5b37700ff31fc1d94"

// 给 git 的平台令牌：一眼就能看出是假值。
const fakeForgeToken = "FAKE-TOKEN-not-a-real-token-0123456789"

// archiveQuery：GET /v1/repos/archive 的查询串。
func archiveQuery(kv ...string) string {
	values := url.Values{}
	for i := 0; i+1 < len(kv); i += 2 {
		values.Set(kv[i], kv[i+1])
	}
	return values.Encode()
}

// tarRow：归档里的一个条目。
type tarRow struct {
	name, link, data string
	typ              byte
	mode, size       int64
	mtime            time.Time
}

func readTarGZ(t *testing.T, body []byte) []tarRow {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("响应体不是 gzip: %v", err)
	}
	var rows []tarRow
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("读 tar: %v", err)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("读 tar 条目 %s: %v", hdr.Name, err)
		}
		rows = append(rows, tarRow{
			name: hdr.Name, link: hdr.Linkname, data: string(data),
			typ: hdr.Typeflag, mode: hdr.Mode, size: hdr.Size, mtime: hdr.ModTime,
		})
	}
	return rows
}

// tarFiles：归档里的常规文件（路径 → 内容）。
func tarFiles(rows []tarRow) map[string]string {
	out := map[string]string{}
	for _, r := range rows {
		if r.typ == tar.TypeReg {
			out[r.name] = r.data
		}
	}
	return out
}

func tarNames(rows []tarRow) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r.name)
	}
	return out
}

// readArchive：读完一个取回来的归档并关掉。→ (字节, 条目)。
func readArchive(t *testing.T, what string, arc *Archive, err error) ([]byte, []tarRow) {
	t.Helper()
	wantNoError(t, what, err)
	body, err := io.ReadAll(arc.Body)
	if closeErr := arc.Body.Close(); closeErr != nil {
		t.Fatalf("%s：关归档: %v", what, closeErr)
	}
	wantNoError(t, what+"：读归档", err)
	return body, readTarGZ(t, body)
}

// seedCount：registerRepo 用过的投递编号的个数（账本里投递编号唯一）。
var seedCount int

// registerRepo：往账本里放一条这个仓库的投递——接入层「见过」这个仓库（AtomGit 模式只给这样的仓库取源码包）。
func registerRepo(t *testing.T, store *Store, repo string) {
	t.Helper()
	seedCount++
	inserted, err := store.InsertDelivery(DeliveryInsert{
		DeliveryID: "seed-" + strconv.Itoa(seedCount), Source: "atomgit", EventHeader: "Push Hook", Repo: repo, Payload: "{}",
	})
	if err != nil || !inserted {
		t.Fatalf("往账本里放仓库 %s 的投递: inserted=%v err=%v", repo, inserted, err)
	}
}

// ── HTTP 入口：拒绝 ──────────────────────────────────────────

func TestArchiveRefusesBeforeTouchingTheRepository(t *testing.T) {
	rt, _ := newTruthServer(t) // 本地目录模式
	const path = "/v1/repos/archive?"

	// 先鉴权、后看查询串：没有令牌时参数再烂也只回 401
	wantBody(t, "没有令牌", apiCall(t, rt, http.MethodGet, path+"repo=x", nil, nil),
		http.StatusUnauthorized, `{"detail":"missing token"}`)
	wantBody(t, "令牌不对", apiCall(t, rt, http.MethodGet, path, map[string]string{"Authorization": "Bearer nope"}, nil),
		http.StatusUnauthorized, `{"detail":"invalid token"}`)

	for _, c := range []struct{ what, query, want string }{
		{"没给 sha", "repo=ohpcd-demo/hello",
			`{"detail":[{"type":"missing","loc":["query","sha"],"msg":"Field required","input":null}]}`},
		{"没给 repo", "sha=5e48f84",
			`{"detail":[{"type":"missing","loc":["query","repo"],"msg":"Field required","input":null}]}`},
		{"sha 太短", "repo=ohpcd-demo/hello&sha=abcdef",
			`{"detail":[{"type":"string_too_short","loc":["query","sha"],"msg":"String should have at least 7 characters","input":"abcdef","ctx":{"min_length":7}}]}`},
		{"sha 太长", "repo=ohpcd-demo/hello&sha=" + strings.Repeat("a", 65),
			`{"detail":[{"type":"string_too_long","loc":["query","sha"],"msg":"String should have at most 64 characters","input":"` +
				strings.Repeat("a", 65) + `","ctx":{"max_length":64}}]}`},
		{"sha 不是十六进制", "repo=ohpcd-demo/hello&sha=zzzzzzz",
			`{"detail":[{"type":"string_pattern_mismatch","loc":["query","sha"],"msg":"String should match pattern '^[0-9a-fA-F]{7,64}$'",` +
				`"input":"zzzzzzz","ctx":{"pattern":"^[0-9a-fA-F]{7,64}$"}}]}`},
		{"ref 太长", "repo=ohpcd-demo/hello&sha=5e48f84&ref=" + strings.Repeat("r", 201),
			`{"detail":[{"type":"string_too_long","loc":["query","ref"],"msg":"String should have at most 200 characters","input":"` +
				strings.Repeat("r", 201) + `","ctx":{"max_length":200}}]}`},
		{"pr 不是整数", "repo=ohpcd-demo/hello&sha=5e48f84&pr=abc",
			`{"detail":[{"type":"int_parsing","loc":["query","pr"],"msg":"Input should be a valid integer, unable to parse string as an integer","input":"abc"}]}`},
		{"pr 是小数", "repo=ohpcd-demo/hello&sha=5e48f84&pr=1.5",
			`{"detail":[{"type":"int_parsing","loc":["query","pr"],"msg":"Input should be a valid integer, unable to parse string as an integer","input":"1.5"}]}`},
		{"pr 大得放不下", "repo=ohpcd-demo/hello&sha=5e48f84&pr=99999999999999999999",
			`{"detail":[{"type":"int_parsing","loc":["query","pr"],"msg":"Input should be a valid integer, unable to parse string as an integer","input":"99999999999999999999"}]}`},
		{"pr 是 0", "repo=ohpcd-demo/hello&sha=5e48f84&pr=0",
			`{"detail":[{"type":"greater_than_equal","loc":["query","pr"],"msg":"Input should be greater than or equal to 1","input":0,"ctx":{"ge":1}}]}`},
		{"pr 是负数", "repo=ohpcd-demo/hello&sha=5e48f84&pr=-3",
			`{"detail":[{"type":"greater_than_equal","loc":["query","pr"],"msg":"Input should be greater than or equal to 1","input":-3,"ctx":{"ge":1}}]}`},
	} {
		wantBody(t, c.what, apiCall(t, rt, http.MethodGet, path+c.query, adminHeader, nil), http.StatusUnprocessableEntity, c.want)
	}

	// repo 不是 owner/name（本地目录模式只要求带斜杠，同取工作流文件那条）
	wantBody(t, "repo 没有斜杠", apiCall(t, rt, http.MethodGet, path+"repo=hello&sha=5e48f84", adminHeader, nil),
		http.StatusBadRequest, `{"detail":"repo 要写成 owner/name"}`)

	// 仓库目录不存在：404。空白的 ref / pr 等于没给
	wantBody(t, "仓库不存在", apiCall(t, rt, http.MethodGet, path+"repo=no/such&sha=abcdef1&ref=&pr=", adminHeader, nil),
		http.StatusNotFound, `{"detail":"repo not found"}`)

	// 路径对、方法不对
	rec := apiCall(t, rt, http.MethodPost, "/v1/repos/archive", adminHeader, nil)
	wantBody(t, "POST", rec, http.StatusMethodNotAllowed, `{"detail":"Method Not Allowed"}`)
	wantEqual(t, "Allow", rec.Header().Get("Allow"), "GET")
}

// ── HTTP 入口 + 本地目录模式：成功路径 ────────────────────────

// localArchiveRepo：在本地仓库根下造一个仓库目录：子目录、可执行文件、几个符号链接（一个指向目录外、一个指向
// 自己）、.git 目录（里面放东西）、子目录里的一个 .git 文件。→ 夹具的根目录与「建成了哪些符号链接」。
func localArchiveRepo(t *testing.T, h *harness) (dir string, links map[string]string) {
	t.Helper()
	const rel = "ohpcd-demo/archive-src/"
	writeRepoFile(t, h, rel+"README.md", []byte("hello\n"))
	writeRepoFile(t, h, rel+"run.sh", []byte("#!/bin/sh\necho hi\n"))
	writeRepoFile(t, h, rel+"sub/c.txt", []byte("sub\n"))
	writeRepoFile(t, h, rel+"sub/.git", []byte("gitdir: ../.git/worktrees/x\n")) // 工作树里的 .git 文件也不进归档
	writeRepoFile(t, h, rel+".git/config", []byte("[core]\n"))
	writeRepoFile(t, h, rel+".git/objects/aa/bb", []byte("object"))
	writeRepoFile(t, h, "outside.txt", []byte("outside\n")) // 在仓库目录之外、仓库根目录之内
	if err := os.Chmod(filepath.Join(h.cfg.LocalRoot, filepath.FromSlash(rel+"run.sh")), 0o755); err != nil {
		t.Fatalf("给 run.sh 加可执行位: %v", err)
	}
	dir = filepath.Join(h.cfg.LocalRoot, filepath.FromSlash(strings.TrimSuffix(rel, "/")))

	// Windows 上没有「开发者模式 / 管理员」时建不了符号链接：建不成的那些不参与断言
	links = map[string]string{}
	for name, target := range map[string]string{
		"link.txt": "README.md",
		"loop":     "loop",
		"outside":  filepath.Join(h.cfg.LocalRoot, "outside.txt"),
	} {
		if err := os.Symlink(target, filepath.Join(dir, name)); err != nil {
			t.Logf("本机建不了符号链接（%s），相关断言跳过: %v", name, err)
			continue
		}
		links[name] = target
	}
	return dir, links
}

func TestArchiveLocalDirectoryBecomesATarballAtTheRepoRoot(t *testing.T) {
	rt, h := newTruthServer(t)
	dir, links := localArchiveRepo(t, h)

	rec := apiCall(t, rt, http.MethodGet, "/v1/repos/archive?"+archiveQuery("repo", "ohpcd-demo/archive-src",
		"sha", strings.ToUpper(archiveSHA), "ref", "feature/x", "pr", "5"), adminHeader, nil) // pr 在本地目录模式被忽略
	wantEqual(t, "状态码", rec.Code, http.StatusOK)
	head := rec.Header()
	wantEqual(t, "Content-Type", head.Get("Content-Type"), "application/gzip")
	wantEqual(t, "Content-Disposition", head.Get("Content-Disposition"),
		`attachment; filename="archive-src-`+archiveSHA[:12]+`.tar.gz"`)
	wantEqual(t, "X-Ohpcd-Archive-Sha（请求里是大写，回的是小写）", head.Get("X-Ohpcd-Archive-Sha"), archiveSHA)
	wantEqual(t, "Cache-Control", head.Get("Cache-Control"), "no-store")
	wantEqual(t, "X-Ohpcd-Archive-Cache", head.Get("X-Ohpcd-Archive-Cache"), "disabled")
	wantEqual(t, "Content-Length", head.Get("Content-Length"), strconv.Itoa(rec.Body.Len()))

	rows := readTarGZ(t, rec.Body.Bytes())
	fileMode, execMode := int64(0o644), int64(0o755)
	if runtime.GOOS == "windows" {
		// Windows 的文件没有权限位：打出来的都是 0666。可执行位保留与否由上面 git 那组用例与
		// TestArchiveHeaderKeepsModeBitsAndMtime 来验（那里不依赖磁盘）
		fileMode, execMode = 0o666, 0o666
	}
	want := []tarRow{{name: "README.md", typ: tar.TypeReg, mode: fileMode, size: 6, data: "hello\n"}}
	if target, ok := links["link.txt"]; ok {
		want = append(want, tarRow{name: "link.txt", typ: tar.TypeSymlink, mode: 0o777, link: target})
	}
	if target, ok := links["loop"]; ok {
		want = append(want, tarRow{name: "loop", typ: tar.TypeSymlink, mode: 0o777, link: target})
	}
	if target, ok := links["outside"]; ok {
		want = append(want, tarRow{name: "outside", typ: tar.TypeSymlink, mode: 0o777, link: target})
	}
	want = append(want,
		tarRow{name: "run.sh", typ: tar.TypeReg, mode: execMode, size: 18, data: "#!/bin/sh\necho hi\n"},
		tarRow{name: "sub/", typ: tar.TypeDir, mode: 0o755},
		tarRow{name: "sub/c.txt", typ: tar.TypeReg, mode: fileMode, size: 4, data: "sub\n"},
	)
	got := rows
	if len(links) < 3 { // 有符号链接没建成：只比建成了的那些
		got = nil
		for _, r := range rows {
			if r.typ != tar.TypeSymlink {
				got = append(got, r)
			}
		}
	}
	// 条目按路径有序；没有外层目录、没有 .git 的任何条目、没有 ./ 前缀
	wantEqual(t, "归档条目", tarNames(got), tarNames(want))
	for i := range got {
		g := got[i]
		w := want[i]
		wantEqual(t, "条目 "+g.name+" 的类型", g.typ, w.typ)
		wantEqual(t, "条目 "+g.name+" 的权限位", g.mode, w.mode)
		wantEqual(t, "条目 "+g.name+" 的大小", g.size, w.size)
		wantEqual(t, "条目 "+g.name+" 的内容", g.data, w.data)
		wantEqual(t, "条目 "+g.name+" 的链接目标", g.link, w.link)
	}
	// 修改时间用文件自己的
	info, err := os.Stat(filepath.Join(dir, "README.md"))
	wantNoError(t, "看 README.md 的修改时间", err)
	wantEqual(t, "README.md 的修改时间", rows[0].mtime.Unix(), info.ModTime().Unix())

	// 同一个目录打两次，字节完全一样（gzip 头不带文件名与时间）
	again := apiCall(t, rt, http.MethodGet, "/v1/repos/archive?"+archiveQuery("repo", "ohpcd-demo/archive-src", "sha", archiveSHA), adminHeader, nil)
	wantEqual(t, "第二次的状态码", again.Code, http.StatusOK)
	if !bytes.Equal(again.Body.Bytes(), rec.Body.Bytes()) {
		t.Fatalf("同一个目录打两次的归档不一样（%d 字节 / %d 字节）", rec.Body.Len(), again.Body.Len())
	}
}

func TestLocalArchiveRefusesPathsOutsideTheRoot(t *testing.T) {
	forge := NewLocalForge(t.TempDir(), nil)
	_, err := forge.Archive(context.Background(), "../escape", archiveSHA, "", 0) // 越界的护栏在 repoDir 里，取源码包与其它入口共用
	wantError(t, "取源码包越界", "ForgeError", err)
	wantEqual(t, "越界的原话", err.Error(), "仓库路径越界: ../escape")

	// 仓库目录不存在：仓库不存在（与 RepoLookup 的结论一致）
	info, err := forge.RepoLookup(context.Background(), "no/such")
	wantNoError(t, "查不存在的仓库", err)
	wantNilPtr(t, "查不存在的仓库", info)
	_, err = forge.Archive(context.Background(), "no/such", archiveSHA, "", 0)
	wantError(t, "取不存在的仓库", "notFoundError", err)
	wantEqual(t, "原因", err.Error(), "repo not found")
}

// ── 小件 ──────────────────────────────────────────────────────

// archiveFakeInfo：archiveHeader 看得到的那几项。
type archiveFakeInfo struct {
	name  string
	mode  fs.FileMode
	size  int64
	mtime time.Time
}

func (i archiveFakeInfo) Name() string       { return i.name }
func (i archiveFakeInfo) Size() int64        { return i.size }
func (i archiveFakeInfo) Mode() fs.FileMode  { return i.mode }
func (i archiveFakeInfo) ModTime() time.Time { return i.mtime }
func (i archiveFakeInfo) IsDir() bool        { return i.mode.IsDir() }
func (i archiveFakeInfo) Sys() any           { return nil }

func TestArchiveHeaderKeepsModeBitsAndMtime(t *testing.T) {
	when := time.Date(2026, 12, 1, 2, 3, 4, 0, time.UTC)
	hdr := archiveHeader(archiveEntry{name: "run.sh", info: archiveFakeInfo{mode: 0o755, size: 14, mtime: when}})
	wantEqual(t, "类型", hdr.Typeflag, byte(tar.TypeReg))
	wantEqual(t, "可执行位保留", hdr.Mode, int64(0o755))
	wantEqual(t, "大小", hdr.Size, int64(14))
	wantEqual(t, "修改时间用文件自己的", hdr.ModTime, when)
	// 文件的修改时间带着零点几秒：tar 只记整秒，向下取整（不是四舍五入——那样会比文件自己的晚一秒）
	hdr = archiveHeader(archiveEntry{name: "x", info: archiveFakeInfo{mode: 0o644, mtime: when.Add(700 * time.Millisecond)}})
	wantEqual(t, "修改时间向下取整到整秒", hdr.ModTime, when)
	hdr = archiveHeader(archiveEntry{name: "run.sh", info: archiveFakeInfo{mode: 0o755, size: 14, mtime: when}})
	// tar 头里的用户 / 组一律是 0（不带本机的用户名与编号）
	wantEqual(t, "不带用户 / 组", []int{hdr.Uid, hdr.Gid}, []int{0, 0})
	if hdr.Uname != "" || hdr.Gname != "" {
		t.Fatalf("归档里带了用户名 / 组名：%q %q", hdr.Uname, hdr.Gname)
	}
	if !hdr.AccessTime.IsZero() || !hdr.ChangeTime.IsZero() {
		t.Fatalf("访问 / 变更时间应当不带：%v %v", hdr.AccessTime, hdr.ChangeTime)
	}

	hdr = archiveHeader(archiveEntry{name: "sub/", info: archiveFakeInfo{mode: fs.ModeDir | 0o700, mtime: when}})
	wantEqual(t, "目录类型", hdr.Typeflag, byte(tar.TypeDir))
	wantEqual(t, "目录一律 0755", hdr.Mode, int64(0o755))

	hdr = archiveHeader(archiveEntry{name: "link", link: "../elsewhere/x", info: archiveFakeInfo{mode: fs.ModeSymlink | 0o777}})
	wantEqual(t, "符号链接类型", hdr.Typeflag, byte(tar.TypeSymlink))
	wantEqual(t, "链接目标", hdr.Linkname, "../elsewhere/x")
	wantEqual(t, "符号链接不带内容", hdr.Size, int64(0))
}

func TestArchiveDispositionCannotBreakTheHeader(t *testing.T) {
	wantEqual(t, "普通仓库名", archiveDisposition("ohpcd-demo/hello", archiveSHA),
		`attachment; filename="hello-5e48f84ad26b.tar.gz"`)
	wantEqual(t, "仓库名里没有斜杠", archiveDisposition("hello", archiveSHA),
		`attachment; filename="hello-5e48f84ad26b.tar.gz"`)
	wantEqual(t, "更深的仓库名取最后一段", archiveDisposition("ohpcd-demo/tools/x", archiveSHA),
		`attachment; filename="x-5e48f84ad26b.tar.gz"`)
	// 引号与反斜杠转义；控制字符与非 ASCII 换成 _，折不断响应头
	wantEqual(t, "带控制字符的仓库名", archiveDisposition("o/x\"\r\n\\注入", archiveSHA),
		`attachment; filename="x\"__\\__-5e48f84ad26b.tar.gz"`)
}

// wantGitEnv：git 子进程的环境里必须有 want 这些条目（一条不差）；GIT_* 只能有这些，HOME 只能有一个
// （进程环境里原有的 GIT_DIR / HOME 都不能带进去）。报错只说少了哪一条、多了哪个变量名——不把整个环境打出来。
func wantGitEnv(t *testing.T, what string, env []string, want ...string) {
	t.Helper()
	for _, kv := range want {
		if !slices.Contains(env, kv) {
			t.Fatalf("%s：子进程的环境里少了 %s", what, kv)
		}
	}
	homes := 0
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		switch {
		case strings.HasPrefix(kv, "HOME="):
			homes++
		case strings.HasPrefix(kv, "GIT_") && !slices.Contains(want, kv):
			t.Fatalf("%s：子进程的环境里多了不该带的 %s", what, name)
		}
	}
	wantEqual(t, what+"：子进程环境里 HOME 的个数", homes, 1)
}

func TestArchiveGitEnvCarriesTheTokenOnlyInConfig(t *testing.T) {
	t.Setenv("GIT_DIR", "/somewhere/else.git") // 进程环境里原有的 GIT_* 不能带进子进程（一个 GIT_DIR 就能让 git 换个仓库）
	t.Setenv("HOME", "/home/nobody")
	t.Setenv("GIT_CONFIG_COUNT", "9")
	t.Setenv("LC_ALL", "zh_CN.UTF-8")

	env := archiveGitEnv("/tmp/h", fakeForgeToken)
	wantGitEnv(t, "带令牌", env, "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1", "HOME=/tmp/h", "LC_ALL=C",
		"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=http.extraHeader",
		"GIT_CONFIG_VALUE_0=Authorization: Basic "+base64.StdEncoding.EncodeToString([]byte("oauth2:"+fakeForgeToken)))
	if !slices.ContainsFunc(env, func(kv string) bool { return strings.HasPrefix(kv, "PATH=") }) {
		t.Fatal("子进程环境里没有 PATH：其余的变量应当照常继承")
	}

	// 没配令牌：不带 http.extraHeader
	wantGitEnv(t, "没有令牌", archiveGitEnv("/tmp/h", ""),
		"GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1", "HOME=/tmp/h", "LC_ALL=C", "GIT_CONFIG_COUNT=0")
}

func TestArchiveSmallPieces(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"7", "7"}, {" 12 ", "12"}, {"0", "0"},
		{"Mon, 07 Dec 2026 01:00:00 GMT", "Mon, 07 Dec 2026 01:00:00 GMT"},
		{"soon", ""}, {"-5", ""}, {"1.5", ""}, {"", ""},
	} {
		wantEqual(t, "Retry-After "+strconv.Quote(c.in), cleanRetryAfter(c.in), c.want)
	}
	for _, c := range []struct {
		entry string
		want  int64
	}{
		{"100644 blob 5e48f84ad26bbd4f71e6d0e5b37700ff31fc1d94       12\ta.txt\n", 12},
		{"120000 blob 5e48f84ad26bbd4f71e6d0e5b37700ff31fc1d94        8\tlink", 8},       // 符号链接按目标的长度算
		{"160000 commit 5e48f84ad26bbd4f71e6d0e5b37700ff31fc1d94        -\tvendor/x", 0}, // 子模块没有大小
		{"100644 blob 5e48f84ad26bbd4f71e6d0e5b37700ff31fc1d94       12\ta\tb.txt", 12},  // 路径里有制表符
		{"garbage", 0},
	} {
		wantEqual(t, "ls-tree 的一条 "+strconv.Quote(c.entry), treeEntrySize(c.entry), c.want)
	}
	// 缓存键 = sha256(仓库名 + NUL + 提交号) 的十六进制
	sum := sha256.Sum256([]byte("ohpcd-demo/hello\x00" + archiveSHA))
	wantEqual(t, "缓存键", archiveCacheKey("ohpcd-demo/hello", archiveSHA), hex.EncodeToString(sum[:]))
	if archiveCacheKey("a/b", archiveSHA) == archiveCacheKey("ohpcd-demo/hello", archiveSHA) {
		t.Fatal("不同仓库的缓存键一样")
	}

	// git 的报错只取第一行、去控制字符、最多 200 个字符
	wantEqual(t, "stderr 第一行", gitErrText("fatal: first line\r\x1b[31m\nmore lines\n", "", nil, "fetch"),
		"fatal: first line[31m")
	wantEqual(t, "stderr 空时取 stdout", gitErrText("", "hint: from stdout\n", nil, "fetch"), "hint: from stdout")
	wantEqual(t, "都没有时兜底", gitErrText("", "", errors.New("exit status 128"), "fetch"), "git fetch 失败（exit status 128）")
	wantEqual(t, "最多 200 个字符", len([]rune(gitErrText("fatal: "+strings.Repeat("x", 300)+"\n", "", nil, "fetch"))), 200)
}

// ── AtomGit 模式 ──────────────────────────────────────────────

func gitPath(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("git")
	if err != nil {
		t.Skipf("本机找不到 git，跳过: %v", err)
	}
	return path
}

// gitFileURL：本地目录的 file:// 地址（Windows 上是 file:///C:/…）。
func gitFileURL(dir string) string {
	path := filepath.ToSlash(dir)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return (&url.URL{Scheme: "file", Path: path}).String()
}

// testGit：测试里跑一条 git 命令。环境与被测代码给子进程的同一套（不读系统里和用户自己的 gitconfig——比如有人
// 全局开了 commit.gpgsign；不带进程环境里原有的 GIT_*），另加固定的提交人与提交时间。
func testGit(t *testing.T, git, home, dir string, args ...string) string {
	t.Helper()
	full := []string{"-c", "core.autocrlf=false", "-c", "commit.gpgsign=false"}
	if dir != "" {
		full = append(full, "-C", dir)
	}
	full = append(full, args...)
	cmd := exec.Command(git, full...)
	cmd.Env = append(archiveGitEnv(home, ""),
		"GIT_AUTHOR_NAME=ohpcd-test", "GIT_AUTHOR_EMAIL=ohpcd-test@example.invalid",
		"GIT_COMMITTER_NAME=ohpcd-test", "GIT_COMMITTER_EMAIL=ohpcd-test@example.invalid",
		"GIT_AUTHOR_DATE=2026-01-01T00:00:00+00:00", "GIT_COMMITTER_DATE=2026-01-01T00:00:00+00:00")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

// gitRemotes：本机的一组临时 git 仓库，冒充平台上的仓库。<base>/ohpcd-demo/hello.git 是基础仓库（先后两个提交），
// <base>/alice/hello-fork.git 是它的一个 fork（多一个只在 fork 上有的提交）。
type gitRemotes struct {
	base           string            // git 地址的基址（file://…）
	oldSHA, newSHA string            // 基础仓库上先后两个提交
	forkSHA        string            // 只在 fork 上有的那个提交
	oldFiles       map[string]string // oldSHA 上的常规文件
	forkFiles      map[string]string // forkSHA 上的常规文件
}

func newGitRemotes(t *testing.T) *gitRemotes {
	t.Helper()
	git := gitPath(t)
	root := t.TempDir()
	home := filepath.Join(root, "home")
	run := func(dir string, args ...string) string { return testGit(t, git, home, dir, args...) }
	put := func(base, rel, content string) {
		t.Helper()
		path := filepath.Join(base, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("建目录 %s: %v", filepath.Dir(path), err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("写文件 %s: %v", path, err)
		}
	}

	origin := filepath.Join(root, "origin")
	run("", "init", "--quiet", "--initial-branch=main", origin)
	put(origin, "a.txt", "one\n")
	put(origin, "sub/c.txt", "sub\n")
	put(origin, "run.sh", "#!/bin/sh\necho one\n")
	run(origin, "add", "-A")
	run(origin, "update-index", "--chmod=+x", "run.sh") // 可执行位记在树里，与磁盘是不是 Windows 无关
	run(origin, "commit", "--quiet", "-m", "one")
	oldSHA := run(origin, "rev-parse", "HEAD")
	put(origin, "a.txt", "two\n")
	put(origin, "b.txt", "two\n")
	run(origin, "add", "-A")
	run(origin, "commit", "--quiet", "-m", "two")
	newSHA := run(origin, "rev-parse", "HEAD")

	remotes := filepath.Join(root, "remotes")
	run("", "clone", "--quiet", "--bare", origin, filepath.Join(remotes, "ohpcd-demo", "hello.git"))
	run("", "clone", "--quiet", "--bare", origin, filepath.Join(remotes, "alice", "hello-fork.git"))
	fork := filepath.Join(root, "fork")
	run("", "clone", "--quiet", filepath.Join(remotes, "alice", "hello-fork.git"), fork)
	put(fork, "fork.txt", "fork\n")
	run(fork, "add", "-A")
	run(fork, "commit", "--quiet", "-m", "fork")
	forkSHA := run(fork, "rev-parse", "HEAD")
	run(fork, "push", "--quiet", "origin", "main")

	oldFiles := map[string]string{"a.txt": "one\n", "sub/c.txt": "sub\n", "run.sh": "#!/bin/sh\necho one\n"}
	forkFiles := map[string]string{"a.txt": "two\n", "b.txt": "two\n", "sub/c.txt": "sub\n", "run.sh": "#!/bin/sh\necho one\n", "fork.txt": "fork\n"}
	return &gitRemotes{base: gitFileURL(remotes), oldSHA: oldSHA, newSHA: newSHA, forkSHA: forkSHA, oldFiles: oldFiles, forkFiles: forkFiles}
}

// gitSpy：记下取源码包时启动的每一条 git 命令。block 在第 n 条（从 0 数）启动之前调用（测试用来拖时间）。
type gitSpy struct {
	mu    sync.Mutex
	cmds  []*exec.Cmd
	block func(n int)
}

func (s *gitSpy) hook(cmd *exec.Cmd) {
	s.mu.Lock()
	n := len(s.cmds)
	s.cmds = append(s.cmds, cmd)
	block := s.block
	s.mu.Unlock()
	if block != nil {
		block(n)
	}
}

func (s *gitSpy) snapshot() []*exec.Cmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*exec.Cmd(nil), s.cmds...)
}

// find：第一条带着某个子命令（fetch / archive …）的命令；没跑过给 nil。
func (s *gitSpy) find(sub string) *exec.Cmd {
	for _, cmd := range s.snapshot() {
		for _, arg := range cmd.Args {
			if arg == sub {
				return cmd
			}
		}
	}
	return nil
}

func (s *gitSpy) count() int { return len(s.snapshot()) }

// newArchiveForge：AtomGit 适配器，平台接口那两步换成假的（仓库存在、夹具里的三个提交存在），git 地址指到本机的
// 临时仓库。token 是给 git 的平台令牌。
func newArchiveForge(t *testing.T, remotes *gitRemotes, token string) (*AtomGitForge, *gitSpy) {
	t.Helper()
	forge := NewAtomGitForge("http://platform.invalid/api/v5", token, 10*time.Second)
	t.Cleanup(func() { _ = forge.Close() })
	forge.archiveBase = remotes.base
	forge.archiveLookup = func(context.Context, string) (*RepoInfo, error) {
		return &RepoInfo{DefaultBranch: "main"}, nil
	}
	forge.archiveExists = func(_ context.Context, _ string, sha string) (bool, error) {
		return sha == remotes.oldSHA || sha == remotes.newSHA || sha == remotes.forkSHA, nil
	}
	spy := &gitSpy{}
	forge.archiveHook = spy.hook
	return forge, spy
}

// isolateArchiveTemp：把系统临时目录换成本测试专属的空目录。取源码包在系统临时目录里建 ohpcd-archive-*，下面几个测试
// 数的是「临时目录里还剩哪些」——同一台机器上还有别的进程在跑这份测试时（另一轮门禁、另一个工作副本），它建的、删的
// 目录会被数进来，所以每个数临时目录的测试都在自己的目录里数。Windows 的 os.TempDir() 每次调用都重新读 TMP / TEMP
// （依次取第一个非空的），Unix 读 TMPDIR；测试结束时 t.TempDir 的清理把整个目录删掉。
func isolateArchiveTemp(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TMP", dir)
	t.Setenv("TEMP", dir)
	t.Setenv("TMPDIR", dir)
}

// tempArchiveDirs：系统临时目录里取源码包留下的目录（取回时建的 ohpcd-archive-*）。调用它的测试先调 isolateArchiveTemp。
func tempArchiveDirs(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(os.TempDir())
	if err != nil {
		t.Fatalf("列临时目录: %v", err)
	}
	var out []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "ohpcd-archive-") {
			out = append(out, e.Name())
		}
	}
	return out
}

// archiveCode：取源码包出的错是不是「某个稳定短语」的那一种。
func archiveCode(t *testing.T, what string, err error, status int, code string) {
	t.Helper()
	var ae *archiveError
	if !errors.As(err, &ae) {
		t.Fatalf("%s: 错的类型不对（要 archiveError）: %T %v", what, err, err)
	}
	wantEqual(t, what+"：状态码", ae.Status, status)
	wantEqual(t, what+"：稳定短语", ae.Code, code)
}

func TestAtomGitArchiveFetchesTheRequestedCommit(t *testing.T) {
	isolateArchiveTemp(t)
	remotes := newGitRemotes(t)
	forge, spy := newArchiveForge(t, remotes, fakeForgeToken)
	// 进程环境里带着 GIT_DIR，也不能让 git 换一个仓库
	t.Setenv("GIT_DIR", filepath.Join(t.TempDir(), "nowhere.git"))
	before := tempArchiveDirs(t)

	arc, err := forge.Archive(context.Background(), "ohpcd-demo/hello", remotes.oldSHA, "main", 0)
	body, rows := readArchive(t, "取较早的那个提交", arc, err)
	wantEqual(t, "缓存状态（没配缓存）", arc.Cache, "disabled")
	wantEqual(t, "提交号", arc.SHA, remotes.oldSHA)
	wantEqual(t, "大小", arc.Size, int64(len(body)))
	// 是那个提交上的文件：不是最新的那个提交（没有 b.txt，a.txt 还是 one）
	wantEqual(t, "较早那个提交上的文件", tarFiles(rows), remotes.oldFiles)
	for _, name := range tarNames(rows) {
		if name == "b.txt" || strings.Contains(name, ".git") || strings.HasPrefix(name, "hello") {
			t.Fatalf("归档里多了不该有的条目 %q：%v", name, tarNames(rows))
		}
	}
	// 可执行位保留、其余文件没有可执行位。具体的八进制值跟着 git 进程的 umask 走（git archive 给可执行文件 0777、
	// 其余 0666，再按 umask 去掉一些位），所以这里只认「有 / 没有可执行位」
	for _, r := range rows {
		if r.typ != tar.TypeReg {
			continue
		}
		if r.name == "run.sh" {
			if r.mode&0o100 == 0 {
				t.Fatalf("run.sh 的可执行位没保留：%#o", r.mode)
			}
		} else if r.mode&0o111 != 0 {
			t.Fatalf("%s 不该带可执行位：%#o", r.name, r.mode)
		}
	}
	// git archive 给提交打包时在最前面放一个 pax 全局头（记着提交号）：解包工具都认得它、会跳过
	if len(rows) == 0 || rows[0].name != "pax_global_header" || rows[0].typ != tar.TypeXGlobalHeader {
		t.Fatalf("归档的第一个条目应当是 git 放的 pax 全局头：%+v", rows)
	}
	wantEqual(t, "取回 + 打包之后临时目录都删掉了", tempArchiveDirs(t), before)

	// 令牌只在子进程的环境变量里，不在任何一条命令的参数里
	fetch := spy.find("fetch")
	if fetch == nil {
		t.Fatalf("没有跑 git fetch；跑过的命令条数 %d", spy.count())
	}
	wantGitEnv(t, "git fetch", fetch.Env, "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_COUNT=1",
		"GIT_CONFIG_KEY_0=http.extraHeader", "GIT_CONFIG_VALUE_0=Authorization: Basic "+
			base64.StdEncoding.EncodeToString([]byte("oauth2:"+fakeForgeToken)))
	for _, cmd := range spy.snapshot() {
		if strings.Contains(strings.Join(cmd.Args, " "), fakeForgeToken) {
			t.Fatalf("令牌进了命令行参数: %v", cmd.Args)
		}
	}
	// 取回的地址是 <基址>/<owner>/<仓库>.git，后面直接跟提交号
	wantContains(t, "git fetch 的参数", strings.Join(fetch.Args, " "),
		" fetch --quiet --no-tags --depth=1 "+remotes.base+"/ohpcd-demo/hello.git "+remotes.oldSHA)
	wantEqual(t, "一步取回 + 打包跑的 git 命令", spy.count(), 5) // init / fetch / rev-parse / ls-tree / archive

	// 没配平台令牌：GIT_CONFIG_COUNT=0，没有 extraHeader
	plain, plainSpy := newArchiveForge(t, remotes, "")
	// 读完就关：归档文件开着的时候 Windows 上删不掉它所在的临时目录
	plainArc, plainErr := plain.Archive(context.Background(), "ohpcd-demo/hello", remotes.oldSHA, "", 0)
	readArchive(t, "没有令牌的取回", plainArc, plainErr)
	wantGitEnv(t, "没有令牌的 git fetch", plainSpy.find("fetch").Env, "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_COUNT=0")
}

func TestAtomGitArchiveCachesByCommit(t *testing.T) {
	remotes := newGitRemotes(t)
	cacheDir := t.TempDir()
	forge, spy := newArchiveForge(t, remotes, "")
	forge.archiveCache = newArchiveCache(cacheDir, 1<<30, nil)

	first := func() *Archive {
		arc, err := forge.Archive(context.Background(), "ohpcd-demo/hello", remotes.oldSHA, "", 0)
		wantNoError(t, "取源码包", err)
		return arc
	}
	arc := first()
	wantEqual(t, "第一次", arc.Cache, "miss")
	firstBody, _ := readArchive(t, "第一次", arc, nil)
	calls := spy.count()

	// 第二次取同一个提交：直接用缓存里的，git 一条都没跑
	arc = first()
	wantEqual(t, "第二次", arc.Cache, "hit")
	secondBody, rows := readArchive(t, "第二次", arc, nil)
	wantEqual(t, "第二次的 git 命令条数", spy.count(), calls)
	wantEqual(t, "两次的内容一样", secondBody, firstBody)
	wantEqual(t, "缓存里的也是那个提交的文件", tarFiles(rows), remotes.oldFiles)

	// 缓存目录里只有这一个文件，名字就是键
	key := archiveCacheKey("ohpcd-demo/hello", remotes.oldSHA)
	entries, err := os.ReadDir(cacheDir)
	wantNoError(t, "列缓存目录", err)
	names := []string{}
	for _, e := range entries {
		names = append(names, e.Name())
	}
	wantEqual(t, "缓存目录", names, []string{key + ".tar.gz"})

	// 另一个提交是另一个键：照样要取
	arc, err = forge.Archive(context.Background(), "ohpcd-demo/hello", remotes.newSHA, "", 0)
	_, rows = readArchive(t, "取另一个提交", arc, err)
	wantEqual(t, "另一个提交", arc.Cache, "miss")
	wantEqual(t, "另一个提交上有 b.txt", tarFiles(rows)["b.txt"], "two\n")
	wantEqual(t, "又取了一次", spy.count(), calls+5)
}

func TestAtomGitArchiveDedupsConcurrentFetches(t *testing.T) {
	remotes := newGitRemotes(t)
	forge, spy := newArchiveForge(t, remotes, "")
	forge.archiveCache = newArchiveCache(t.TempDir(), 1<<30, nil)
	release := make(chan struct{})
	spy.block = func(n int) {
		if n == 0 {
			<-release // 第一条 git 命令先别启动：等别的请求都排上队
		}
	}
	get := func() archiveResult {
		arc, err := forge.Archive(context.Background(), "ohpcd-demo/hello", remotes.oldSHA, "", 0)
		if arc != nil {
			arc.Body.Close()
		}
		return archiveResult{arc, err}
	}
	const want = 4
	results := make(chan archiveResult, want)
	go func() { results <- get() }()
	time.Sleep(300 * time.Millisecond) // 第一个已经在取了
	for i := 1; i < want; i++ {
		go func() { results <- get() }()
	}
	time.Sleep(300 * time.Millisecond) // 后来的都在等那一次
	close(release)

	states := map[string]int{}
	for i := 0; i < want; i++ {
		r := <-results
		wantNoError(t, "并发的取源码包", r.err)
		states[r.arc.Cache]++
	}
	wantEqual(t, "命中情况（一次取回，其余等着用缓存）", states, map[string]int{"miss": 1, "hit": want - 1})
	wantEqual(t, "同一个提交只取了一次", spy.count(), 5)
}

// archiveResult：一次取源码包的结果（并发用例里跨协程传）。
type archiveResult struct {
	arc *Archive
	err error
}

func TestAtomGitArchiveWaiterDoesNotInheritTheLeadersCancellation(t *testing.T) {
	remotes := newGitRemotes(t)
	forge, spy := newArchiveForge(t, remotes, "")
	forge.archiveCache = newArchiveCache(t.TempDir(), 1<<30, nil)
	release := make(chan struct{})
	spy.block = func(n int) {
		if n == 0 {
			<-release
		}
	}
	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	leader := make(chan error, 1)
	go func() {
		arc, err := forge.Archive(leaderCtx, "ohpcd-demo/hello", remotes.oldSHA, "", 0)
		if arc != nil {
			arc.Body.Close()
		}
		leader <- err
	}()
	time.Sleep(300 * time.Millisecond)
	cancelLeader() // 排在第一个的请求：调用方走了
	waiter := make(chan archiveResult, 1)
	go func() {
		arc, err := forge.Archive(context.Background(), "ohpcd-demo/hello", remotes.oldSHA, "", 0)
		if arc != nil {
			arc.Body.Close()
		}
		waiter <- archiveResult{arc, err}
	}()
	time.Sleep(300 * time.Millisecond)
	close(release)

	if err := <-leader; !errors.Is(err, context.Canceled) {
		t.Fatalf("走在前面的那个请求被取消，应当按取消返回，得到 %v", err)
	}
	got := <-waiter
	wantNoError(t, "等着的那一个自己取了一次", got.err)
	wantEqual(t, "等着的那一个", got.arc.Cache, "miss")
}

func TestAtomGitArchiveFailsCleanly(t *testing.T) {
	isolateArchiveTemp(t)
	remotes := newGitRemotes(t)
	before := tempArchiveDirs(t)

	// 本机没有 git：503，detail 以 git_missing 开头
	forge := NewAtomGitForge("http://platform.invalid/api/v5", "", time.Second)
	t.Cleanup(func() { _ = forge.Close() })
	forge.archiveGit = filepath.Join(t.TempDir(), "no-such-git")
	forge.archiveLookup = func(context.Context, string) (*RepoInfo, error) { return &RepoInfo{}, nil }
	forge.archiveExists = func(context.Context, string, string) (bool, error) { return true, nil }
	_, err := forge.Archive(context.Background(), "ohpcd-demo/hello", remotes.oldSHA, "", 0)
	archiveCode(t, "没有 git", err, http.StatusServiceUnavailable, "git_missing")
	rt, h := newArchiveServer(t, forge)
	registerRepo(t, h.store, "ohpcd-demo/hello")
	wantBody(t, "没有 git 的应答", apiCall(t, rt, http.MethodGet, "/v1/repos/archive?"+
		archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.oldSHA), adminHeader, nil),
		http.StatusServiceUnavailable, `{"detail":`+jsonQuote(t, err.Error())+`}`)

	// 平台说提交在、git 那边取不到：502，detail 以 git_fetch_failed 开头，只有一行、不长
	forge, _ = newArchiveForge(t, remotes, "")
	forge.archiveExists = func(context.Context, string, string) (bool, error) { return true, nil }
	_, err = forge.Archive(context.Background(), "ohpcd-demo/hello", strings.Repeat("0", 40), "", 0)
	archiveCode(t, "取不到的提交", err, http.StatusBadGateway, "git_fetch_failed")
	var ae *archiveError
	errors.As(err, &ae)
	wantEqual(t, "只有一行", strings.Count(ae.Why, "\n"), 0)
	if n := len([]rune(ae.Why)); n > 200 {
		t.Fatalf("detail 里的报错原文有 %d 个字符（要不超过 200）", n)
	}

	// 超过大小上限：502，archive_too_large；没走到打包那一步
	limit := maxArchiveBytes
	maxArchiveBytes = 5
	forge, spy := newArchiveForge(t, remotes, "")
	_, err = forge.Archive(context.Background(), "ohpcd-demo/hello", remotes.oldSHA, "", 0)
	maxArchiveBytes = limit
	archiveCode(t, "超过上限", err, http.StatusBadGateway, "archive_too_large")
	if spy.find("archive") != nil {
		t.Fatal("超过上限还是打了包")
	}

	// 超过时限：502，git_timeout
	forge, spy = newArchiveForge(t, remotes, "")
	spy.block = func(n int) {
		if n == 0 {
			time.Sleep(400 * time.Millisecond)
		}
	}
	timeout := archiveTimeout
	archiveTimeout = 100 * time.Millisecond
	_, err = forge.Archive(context.Background(), "ohpcd-demo/hello", remotes.oldSHA, "", 0)
	archiveTimeout = timeout
	archiveCode(t, "超过时限", err, http.StatusBadGateway, "git_timeout")

	// 出错的这些路走完，临时目录也都删掉了
	wantEqual(t, "临时目录", tempArchiveDirs(t), before)
}

func TestAtomGitArchiveGateIsBounded(t *testing.T) {
	remotes := newGitRemotes(t)
	forge, _ := newArchiveForge(t, remotes, "")
	archiveGate <- struct{}{} // 两个位置都占着
	archiveGate <- struct{}{}
	t.Cleanup(func() { <-archiveGate; <-archiveGate })

	// 等不到并发闸、请求被取消：按取消处理
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(200 * time.Millisecond)
		cancel()
	}()
	_, err := forge.Archive(ctx, "ohpcd-demo/hello", remotes.oldSHA, "", 0)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("等并发闸时被取消，应当按取消返回，得到 %v", err)
	}

	// 等不到并发闸、超过了总时限：git_timeout
	timeout := archiveTimeout
	archiveTimeout = 150 * time.Millisecond
	_, err = forge.Archive(context.Background(), "ohpcd-demo/hello", remotes.oldSHA, "", 0)
	archiveTimeout = timeout
	archiveCode(t, "等并发闸直到超时", err, http.StatusBadGateway, "git_timeout")
}

// ── AtomGit 模式：经 HTTP 入口，平台是假平台 ──────────────────

// newArchiveServer：接入层走给定的 AtomGit 适配器（git 地址由调用方在适配器上设），小库与假控制面是 harness 的。
func newArchiveServer(t *testing.T, forge *AtomGitForge) (*Runtime, *harness) {
	t.Helper()
	h := newHarness(t, nil)
	cfg := *h.cfg
	cfg.ForgeMode = "atomgit"
	rt := &Runtime{
		cfg: &cfg, log: testLogger(t), red: logx.NewRedactor(),
		store: h.store, forge: forge, control: h.control, engine: h.engine,
	}
	rt.handler = rt.buildHandler()
	return rt, h
}

// prReply：假平台对「查一个合并请求」的应答——头提交在 head 说的那个仓库上。
func prReply(head, headSHA string) func(http.ResponseWriter, *http.Request) {
	return replyJSON(http.StatusOK, map[string]any{
		"number": int64(7),
		"head": map[string]any{
			"ref": "feature/x", "sha": headSHA,
			"repo": map[string]any{"full_name": head},
		},
	})
}

// configAtomForge：取出 atomgit 模式下配置里那一个适配器。按仓库取令牌的一层包在它外面（forge_token.go），
// 这里拿的是内层——核对源码包的地址与缓存设置、在测试里改它们，都对着这一个。
func configAtomForge(t *testing.T, rt *Runtime) *AtomGitForge {
	t.Helper()
	wrapped, ok := rt.forge.(*perRepoForge)
	if !ok {
		t.Fatalf("AtomGit 模式的适配器不对: %T", rt.forge)
	}
	base, ok := wrapped.base.(*AtomGitForge)
	if !ok {
		t.Fatalf("AtomGit 模式内层的适配器不对: %T", wrapped.base)
	}
	return base
}

// atomArchiveServer：接入层走真的 AtomGit 适配器——平台是假平台（按顺序回放 replies），git 指到本机的临时仓库。
// 账本里登记了 ohpcd-demo/hello。→ 入口、假平台、记 git 命令的 spy。
func atomArchiveServer(t *testing.T, remotes *gitRemotes, replies ...func(http.ResponseWriter, *http.Request)) (*Runtime, *fakeForge, *gitSpy) {
	t.Helper()
	rt, f, h := newAtomGitServer(t, replies...)
	forge := rt.forge.(*AtomGitForge)
	forge.archiveBase = remotes.base
	spy := &gitSpy{}
	forge.archiveHook = spy.hook
	registerRepo(t, h.store, "ohpcd-demo/hello")
	return rt, f, spy
}

func TestAtomGitArchiveOnlyServesReposTheIngressHasSeen(t *testing.T) {
	remotes := newGitRemotes(t)
	rt, f, spy := atomArchiveServer(t, remotes)
	const path = "/v1/repos/archive?"

	// 账本里没出现过的仓库：404。不问平台（fork 在平台上是存在的）、也不碰 git——不然拿着这个接口就能让接入层
	// 带着平台令牌去任意仓库取代码
	wantBody(t, "没登记过的仓库",
		apiCall(t, rt, http.MethodGet, path+archiveQuery("repo", "alice/hello-fork", "sha", remotes.forkSHA), adminHeader, nil),
		http.StatusNotFound, `{"detail":"repo not found"}`)
	wantBody(t, "没登记过的仓库（带了合并请求编号）",
		apiCall(t, rt, http.MethodGet, path+archiveQuery("repo", "alice/hello-fork", "sha", remotes.forkSHA, "pr", "7"), adminHeader, nil),
		http.StatusNotFound, `{"detail":"repo not found"}`)
	f.wantRequests(t, nil)
	wantEqual(t, "起过的 git 命令", spy.count(), 0)
}

// TestAtomGitArchiveWithoutPullRequestAsksThePlatformFirst：不带 pr 时从 repo 自己取，取之前先用平台接口确认仓库与提交都在。
func TestAtomGitArchiveWithoutPullRequestAsksThePlatformFirst(t *testing.T) {
	remotes := newGitRemotes(t)
	rt, f, spy := atomArchiveServer(t, remotes)
	registerRepo(t, rt.store, "Ohpcd-Demo/Hello") // 账本里的写法与请求里的大小写不同也算见过
	const path = "/v1/repos/archive?"
	const branches = "GET /repos/ohpcd-demo/hello/branches?page=1&per_page=100"

	// 平台说没有这个仓库：404（与没登记过的同一个说法）
	f.next = append(f.next, reply(http.StatusNotFound, `{"message":"Not Found"}`))
	wantBody(t, "平台上没有这个仓库", apiCall(t, rt, http.MethodGet,
		path+archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.oldSHA), adminHeader, nil),
		http.StatusNotFound, `{"detail":"repo not found"}`)

	// 仓库在、提交不在：404
	f.next = append(f.next,
		replyJSON(http.StatusOK, []any{map[string]any{"name": "main", "default_branch": true}}),
		reply(http.StatusNotFound, `{"message":"Not Found"}`))
	wantBody(t, "没有这个提交", apiCall(t, rt, http.MethodGet,
		path+archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.oldSHA), adminHeader, nil),
		http.StatusNotFound, `{"detail":"commit not found"}`)

	// 平台拒了：502，detail 只有固定的错误码 forge_error（平台的原话在服务端日志里）；平台 5xx 同样是 502
	f.next = append(f.next, reply(http.StatusForbidden, `{"message":"forbidden"}`))
	wantBody(t, "平台拒绝", apiCall(t, rt, http.MethodGet,
		path+archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.oldSHA), adminHeader, nil),
		http.StatusBadGateway, `{"detail":"forge_error"}`)
	f.next = append(f.next, reply(http.StatusInternalServerError, `{"message":"boom"}`))
	wantBody(t, "平台出错", apiCall(t, rt, http.MethodGet,
		path+archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.oldSHA), adminHeader, nil),
		http.StatusBadGateway, `{"detail":"forge_error"}`)

	// 都在：200。请求里的提交号是大写也行——回在头里的是取回并核对过的那个（小写）；归档里是那个提交上的文件
	f.next = append(f.next,
		replyJSON(http.StatusOK, []any{map[string]any{"name": "main", "default_branch": true}}),
		replyJSON(http.StatusOK, map[string]any{"sha": remotes.oldSHA}))
	rec := apiCall(t, rt, http.MethodGet, path+archiveQuery("repo", "ohpcd-demo/hello", "sha", strings.ToUpper(remotes.oldSHA)),
		adminHeader, nil)
	wantEqual(t, "状态码", rec.Code, http.StatusOK)
	wantEqual(t, "Content-Type", rec.Header().Get("Content-Type"), "application/gzip")
	wantEqual(t, "Content-Disposition", rec.Header().Get("Content-Disposition"),
		`attachment; filename="hello-`+remotes.oldSHA[:12]+`.tar.gz"`)
	wantEqual(t, "X-Ohpcd-Archive-Sha", rec.Header().Get("X-Ohpcd-Archive-Sha"), remotes.oldSHA)
	wantEqual(t, "X-Ohpcd-Archive-Cache", rec.Header().Get("X-Ohpcd-Archive-Cache"), "disabled")
	wantEqual(t, "Cache-Control", rec.Header().Get("Cache-Control"), "no-store")
	wantEqual(t, "Content-Length", rec.Header().Get("Content-Length"), strconv.Itoa(rec.Body.Len()))
	wantEqual(t, "归档里的文件", tarFiles(readTarGZ(t, rec.Body.Bytes())), remotes.oldFiles)

	// 请求里的仓库名大小写与账本里的不同：账本这一关照样算见过，接着拿请求里的写法去问平台。平台对仓库名区分大小写
	// （实测 AtomGit：只改大小写的 git 地址回 403、网页与仓库接口回 404），所以平台说没有这个仓库 → 404，不起 git。
	// 假平台按顺序回话，这里给它排的就是平台对这种写法的真实应答；测试里的 git 地址是本机目录，Windows 上不区分大小写，
	// 所以这一轮不能靠「取不到」来体现，只能靠平台的应答
	gitBefore := spy.count()
	f.next = append(f.next, reply(http.StatusNotFound, `{"message":"Not Found"}`))
	wantBody(t, "大小写与平台上不同的写法", apiCall(t, rt, http.MethodGet,
		path+archiveQuery("repo", "OHPCD-DEMO/HELLO", "sha", remotes.oldSHA), adminHeader, nil),
		http.StatusNotFound, `{"detail":"repo not found"}`)
	wantEqual(t, "平台说没有这个仓库时起过的 git 命令", spy.count(), gitBefore)

	// 缩写的提交号：AtomGit 模式要完整的（git 按提交号浅取只认完整提交号）。422，不去问平台
	for _, bad := range []string{"5e48f84", strings.Repeat("a", 39), strings.Repeat("g", 40)} {
		rec := apiCall(t, rt, http.MethodGet, path+archiveQuery("repo", "ohpcd-demo/hello", "sha", bad), adminHeader, nil)
		wantBody(t, "提交号 "+bad, rec, http.StatusUnprocessableEntity,
			`{"detail":[{"type":"string_pattern_mismatch","loc":["query","sha"],"msg":"String should match pattern '`+fullSHARe.String()+`'",`+
				`"input":`+jsonQuote(t, bad)+`,"ctx":{"pattern":"`+fullSHARe.String()+`"}}]}`)
	}
	// 仓库名不是 owner/name 两段普通目录名：400（它要被拼进平台接口的路径与 git 地址）
	for _, bad := range []string{"hello", "ohpcd-demo/hello/extra", "ohpcd-demo/..", "./hello"} {
		wantBody(t, "仓库名 "+bad, apiCall(t, rt, http.MethodGet, path+archiveQuery("repo", bad, "sha", remotes.oldSHA), adminHeader, nil),
			http.StatusBadRequest, `{"detail":"repo 要写成 owner/name"}`)
	}
	// 平台收到过的请求：上面每一轮各一到两次；大小写不同的那一轮用的也是请求里的写法
	f.wantRequests(t, []string{branches, branches, "GET /repos/ohpcd-demo/hello/commits/" + remotes.oldSHA, branches, branches,
		branches, "GET /repos/ohpcd-demo/hello/commits/" + remotes.oldSHA, "GET /repos/OHPCD-DEMO/HELLO/branches?page=1&per_page=100"})
}

// TestAtomGitArchiveResolvesThePullRequestHead：带了 pr 时提交从哪里取，由平台说的合并请求头提交所在仓库决定。
func TestAtomGitArchiveResolvesThePullRequestHead(t *testing.T) {
	remotes := newGitRemotes(t)
	const path = "/v1/repos/archive?"

	// 头提交在 fork 上：从 fork 的 git 地址取（令牌仍然只经环境变量交给 git）
	rt, f, spy := atomArchiveServer(t, remotes, prReply("alice/hello-fork", remotes.forkSHA),
		replyJSON(http.StatusOK, map[string]any{"sha": remotes.forkSHA}))
	rec := apiCall(t, rt, http.MethodGet, path+archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.forkSHA, "pr", "7"), adminHeader, nil)
	wantEqual(t, "fork：状态码", rec.Code, http.StatusOK)
	wantEqual(t, "fork：归档里的文件", tarFiles(readTarGZ(t, rec.Body.Bytes())), remotes.forkFiles)
	wantEqual(t, "fork：X-Ohpcd-Archive-Sha", rec.Header().Get("X-Ohpcd-Archive-Sha"), remotes.forkSHA)
	wantEqual(t, "fork：Content-Disposition 用的是基础仓库的名字", rec.Header().Get("Content-Disposition"),
		`attachment; filename="hello-`+remotes.forkSHA[:12]+`.tar.gz"`)
	f.wantRequests(t, []string{"GET /repos/ohpcd-demo/hello/pulls/7", "GET /repos/alice/hello-fork/commits/" + remotes.forkSHA})
	fetch := spy.find("fetch")
	if fetch == nil {
		t.Fatalf("fork：没有跑 git fetch；跑过的命令条数 %d", spy.count())
	}
	wantContains(t, "fork：git fetch 的地址", strings.Join(fetch.Args, " "),
		remotes.base+"/alice/hello-fork.git "+remotes.forkSHA)

	// 本仓的合并请求（平台给的仓库名与请求里的是同一个，大小写不同也算）：就从 repo 取，不去碰别的仓库
	rt, f, spy = atomArchiveServer(t, remotes, prReply("OHPCD-DEMO/HELLO", remotes.oldSHA),
		replyJSON(http.StatusOK, map[string]any{"sha": remotes.oldSHA}))
	rec = apiCall(t, rt, http.MethodGet, path+archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.oldSHA, "pr", "7"), adminHeader, nil)
	wantEqual(t, "本仓：状态码", rec.Code, http.StatusOK)
	wantEqual(t, "本仓：归档里的文件", tarFiles(readTarGZ(t, rec.Body.Bytes())), remotes.oldFiles)
	wantEqual(t, "本仓：X-Ohpcd-Archive-Cache", rec.Header().Get("X-Ohpcd-Archive-Cache"), "disabled")
	f.wantRequests(t, []string{"GET /repos/ohpcd-demo/hello/pulls/7", "GET /repos/ohpcd-demo/hello/commits/" + remotes.oldSHA})
	wantContains(t, "本仓：git fetch 的地址", strings.Join(spy.find("fetch").Args, " "),
		remotes.base+"/ohpcd-demo/hello.git "+remotes.oldSHA)

	// 平台说合并请求不存在（或令牌无权看）：404，detail 以 pull_request_not_found 开头；不去查提交、不碰 git
	for _, c := range []struct {
		what   string
		reply  func(http.ResponseWriter, *http.Request)
		detail string
	}{
		{"平台回 404", reply(http.StatusNotFound, `{"message":"Not Found"}`), "pull_request_not_found: 合并请求 #7 不存在或无权查看"},
		{"平台回了一个空值", reply(http.StatusOK, `null`), "pull_request_not_found: 合并请求 #7 不存在或无权查看"},
		{"返回里没有头提交所在的仓库", replyJSON(http.StatusOK, map[string]any{"number": int64(7), "head": map[string]any{"sha": remotes.oldSHA}}),
			"pull_request_not_found: 合并请求 #7 的头提交在哪个仓库，平台接口没有给"},
		{"头提交所在的仓库不是 owner/name", prReply("alice/hello-fork/extra", remotes.forkSHA),
			"pull_request_not_found: 合并请求 #7 的头提交所在仓库的名字不是 owner/name"},
	} {
		rt, f, spy = atomArchiveServer(t, remotes, c.reply)
		rec = apiCall(t, rt, http.MethodGet, path+archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.oldSHA, "pr", "7"), adminHeader, nil)
		wantBody(t, c.what, rec, http.StatusNotFound, `{"detail":"`+c.detail+`"}`)
		f.wantRequests(t, []string{"GET /repos/ohpcd-demo/hello/pulls/7"})
		wantEqual(t, c.what+"：起过的 git 命令", spy.count(), 0)
	}

	// fork 上没有这个提交：404
	rt, f, _ = atomArchiveServer(t, remotes, prReply("alice/hello-fork", remotes.oldSHA), reply(http.StatusNotFound, `{}`))
	wantBody(t, "fork 上没有这个提交", apiCall(t, rt, http.MethodGet,
		path+archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.oldSHA, "pr", "7"), adminHeader, nil),
		http.StatusNotFound, `{"detail":"commit not found"}`)
	f.wantRequests(t, []string{"GET /repos/ohpcd-demo/hello/pulls/7", "GET /repos/alice/hello-fork/commits/" + remotes.oldSHA})
}

// TestAtomGitArchiveRejectsABadPullRequestNumber：pr 不是正整数 → 422（同 pydantic 的报错形状），不去问平台、不碰 git。
func TestAtomGitArchiveRejectsABadPullRequestNumber(t *testing.T) {
	remotes := newGitRemotes(t)
	rt, f, spy := atomArchiveServer(t, remotes)
	for _, c := range []struct{ what, value, want string }{
		{"不是整数", "abc", `{"detail":[{"type":"int_parsing","loc":["query","pr"],"msg":"Input should be a valid integer, unable to parse string as an integer","input":"abc"}]}`},
		{"是 0", "0", `{"detail":[{"type":"greater_than_equal","loc":["query","pr"],"msg":"Input should be greater than or equal to 1","input":0,"ctx":{"ge":1}}]}`},
		{"是负数", "-3", `{"detail":[{"type":"greater_than_equal","loc":["query","pr"],"msg":"Input should be greater than or equal to 1","input":-3,"ctx":{"ge":1}}]}`},
	} {
		wantBody(t, c.what, apiCall(t, rt, http.MethodGet, "/v1/repos/archive?"+
			archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.oldSHA, "pr", c.value), adminHeader, nil),
			http.StatusUnprocessableEntity, c.want)
	}
	f.wantRequests(t, nil)
	wantEqual(t, "起过的 git 命令", spy.count(), 0)
}

func TestAtomGitArchiveCachesThePullRequestLookup(t *testing.T) {
	remotes := newGitRemotes(t)
	rt, f, _ := atomArchiveServer(t, remotes)
	call := func(number string) *httptest.ResponseRecorder {
		return apiCall(t, rt, http.MethodGet, "/v1/repos/archive?"+
			archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.forkSHA, "pr", number), adminHeader, nil)
	}
	get := func(number string) *httptest.ResponseRecorder {
		f.next = append(f.next, prReply("alice/hello-fork", remotes.forkSHA), replyJSON(http.StatusOK, map[string]any{"sha": remotes.forkSHA}))
		return call(number)
	}
	// 同一个合并请求取两次：只问平台一次「头提交在哪个仓库」（提交在不在每次都查——合并请求会推新提交，那个缓存不得）
	wantEqual(t, "第一次", get("7").Code, http.StatusOK)
	wantEqual(t, "第二次", get("7").Code, http.StatusOK)
	const pull = "GET /repos/ohpcd-demo/hello/pulls/7"
	commit := "GET /repos/alice/hello-fork/commits/" + remotes.forkSHA
	f.wantRequests(t, []string{pull, commit, commit})

	// 没查到的不记：合并请求不存在问了两次就是两次（上面第二次取只消耗了一条应答，剩下的一条先丢掉）
	f.next = nil
	for _, what := range []string{"不存在的合并请求", "还是不存在"} {
		f.next = append(f.next, reply(http.StatusNotFound, `{}`))
		wantBody(t, what, call("8"), http.StatusNotFound, `{"detail":"pull_request_not_found: 合并请求 #8 不存在或无权查看"}`)
	}

	// 查到的过一阵就忘：把那条记录的时间拨回两分钟前，再取就重新问平台
	forge := rt.forge.(*AtomGitForge)
	forge.prHeads.mu.Lock()
	if e, ok := forge.prHeads.entries["ohpcd-demo/hello\x007"]; ok {
		e.at = time.Now().Add(-2 * prHeadTTL)
		forge.prHeads.entries["ohpcd-demo/hello\x007"] = e
	}
	forge.prHeads.mu.Unlock()
	wantEqual(t, "过期后再取", get("7").Code, http.StatusOK)
	f.wantRequests(t, []string{pull, commit, commit,
		"GET /repos/ohpcd-demo/hello/pulls/8", "GET /repos/ohpcd-demo/hello/pulls/8",
		pull, commit})
}

func TestPullRequestHeadCacheIsShortLived(t *testing.T) {
	var c prHeadCache
	if _, ok := c.get("a/b\x007"); ok {
		t.Fatal("还没记过就有了")
	}
	c.put("a/b\x007", "alice/fork")
	head, ok := c.get("a/b\x007")
	wantBool(t, "记过的", ok, true)
	wantEqual(t, "记下的仓库", head, "alice/fork")

	// 过期即忘
	c.mu.Lock()
	e := c.entries["a/b\x007"]
	e.at = time.Now().Add(-2 * prHeadTTL)
	c.entries["a/b\x007"] = e
	c.mu.Unlock()
	if _, ok := c.get("a/b\x007"); ok {
		t.Fatal("过了时限还在")
	}

	// 满了：先把过期的清掉，还满就全清（都只管一分钟的短期缓存，丢了再去问就是）
	c.put("old\x001", "x/y")
	c.mu.Lock()
	e = c.entries["old\x001"]
	e.at = time.Now().Add(-2 * prHeadTTL)
	c.entries["old\x001"] = e
	c.mu.Unlock()
	for i := 0; i < prHeadMax; i++ {
		c.put("full\x00"+strconv.Itoa(i), "x/y")
	}
	_, stale := c.get("old\x001")
	_, kept := c.get("full\x000")
	wantBool(t, "过期的被清掉", stale, false)
	wantBool(t, "没满之前放的还在", kept, true)
	c.put("full\x00one-too-many", "x/y") // 放不下了：全清，只留这一个
	_, kept = c.get("full\x000")
	_, fresh := c.get("full\x00one-too-many")
	wantBool(t, "满了之后更早的都没了", kept, false)
	wantBool(t, "刚放进去的在", fresh, true)
}

func TestAtomGitArchivePassesPlatformRateLimitThrough(t *testing.T) {
	remotes := newGitRemotes(t)
	rateLimited := func(retryAfter string) func(http.ResponseWriter, *http.Request) {
		return func(w http.ResponseWriter, _ *http.Request) {
			if retryAfter != "" {
				w.Header().Set("Retry-After", retryAfter)
			}
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"message":"rate limited"}`)
		}
	}
	const path = "/v1/repos/archive?"
	// 平台限流：429；平台说了等多久就透传 Retry-After，没说 / 说得不合法就不给这个头
	for _, c := range []struct{ what, retryAfter, want string }{
		{"平台说了等多久", "9", "9"},
		{"平台说的是 HTTP 日期", "Mon, 07 Dec 2026 01:00:00 GMT", "Mon, 07 Dec 2026 01:00:00 GMT"},
		{"平台没说等多久", "", ""},
		{"说得不是合法的写法", "soon", ""},
	} {
		rt, f, _ := atomArchiveServer(t, remotes, rateLimited(c.retryAfter))
		rec := apiCall(t, rt, http.MethodGet, path+archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.oldSHA), adminHeader, nil)
		wantBody(t, c.what, rec, http.StatusTooManyRequests, `{"detail":"ForgeError: GET /repos/ohpcd-demo/hello/branches: HTTP 429"}`)
		wantEqual(t, c.what+"：Retry-After", rec.Header().Get("Retry-After"), c.want)
		f.wantRequests(t, []string{"GET /repos/ohpcd-demo/hello/branches?page=1&per_page=100"})
	}
	// 查合并请求那一步被限流：一样
	rt, f, _ := atomArchiveServer(t, remotes, rateLimited("30"))
	rec := apiCall(t, rt, http.MethodGet, path+archiveQuery("repo", "ohpcd-demo/hello", "sha", remotes.forkSHA, "pr", "7"), adminHeader, nil)
	wantBody(t, "查合并请求被限流", rec, http.StatusTooManyRequests, `{"detail":"ForgeError: GET /repos/ohpcd-demo/hello/pulls/7: HTTP 429"}`)
	wantEqual(t, "查合并请求被限流：Retry-After", rec.Header().Get("Retry-After"), "30")
	f.wantRequests(t, []string{"GET /repos/ohpcd-demo/hello/pulls/7"})
}

// ── 按提交号缓存的清理 ────────────────────────────────────────

func TestArchiveCacheTrimsOldestFirst(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	seed := func(name string, size int, age time.Duration) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, bytes.Repeat([]byte("x"), size), 0o600); err != nil {
			t.Fatalf("放 %s: %v", name, err)
		}
		if err := os.Chtimes(path, now.Add(-age), now.Add(-age)); err != nil {
			t.Fatalf("改 %s 的时间: %v", name, err)
		}
	}
	names := func() []string {
		t.Helper()
		entries, err := os.ReadDir(dir)
		wantNoError(t, "列缓存目录", err)
		out := []string{}
		for _, e := range entries {
			if e.Type().IsRegular() { // 只数文件：里面的目录（sub）不参与
				out = append(out, e.Name())
			}
		}
		sort.Strings(out)
		return out
	}
	seed("old.tar.gz", 600, 3*time.Hour)
	seed("new.tar.gz", 300, 2*time.Hour)
	seed("keep.tar.gz", 200, time.Hour)
	seed("stale.part", 50, 2*time.Hour) // 进程被杀时留下的半截文件
	seed("fresh.part", 50, 0)
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o755); err != nil { // 目录不参与
		t.Fatalf("建子目录: %v", err)
	}

	cache := newArchiveCache(dir, 500, nil)
	cache.trim("keep.tar.gz")
	wantEqual(t, "超了：删最旧的，直到不超；顺带清掉放久了的半截文件", names(),
		[]string{"fresh.part", "keep.tar.gz", "new.tar.gz"})

	cache.max = 100
	cache.trim("keep.tar.gz")
	wantEqual(t, "删光了还超：刚放进去的那个留着", names(), []string{"fresh.part", "keep.tar.gz"})

	cache.max = 1 << 40
	cache.trim("keep.tar.gz")
	wantEqual(t, "没超：什么都不动", names(), []string{"fresh.part", "keep.tar.gz"})

	// 目录不存在：什么都不做
	newArchiveCache(filepath.Join(dir, "no-such-dir"), 1, nil).trim("x")
	if info, err := os.Stat(filepath.Join(dir, "sub")); err != nil || !info.IsDir() {
		t.Fatalf("清理动了缓存目录里的子目录: %v", err)
	}
}

func TestAtomGitArchiveServesEvenWhenTheCacheIsBroken(t *testing.T) {
	isolateArchiveTemp(t)
	remotes := newGitRemotes(t)
	forge, _ := newArchiveForge(t, remotes, "")
	// 缓存目录的位置上是一个普通文件：建不了目录，放不进去
	blocked := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(blocked, []byte("x"), 0o600); err != nil {
		t.Fatalf("造一个挡路的文件: %v", err)
	}
	forge.archiveCache = newArchiveCache(blocked, 1<<30, nil)
	before := tempArchiveDirs(t)

	arc, err := forge.Archive(context.Background(), "ohpcd-demo/hello", remotes.oldSHA, "", 0)
	// 这一次照常供，只是不缓存（miss）；文件还在临时目录里，Close 时删掉
	wantEqual(t, "状态", arc.Cache, "miss")
	if filepath.Dir(arc.Body.(*archiveFile).path) == blocked {
		t.Fatal("归档被放进了那个不是目录的地方")
	}
	_, rows := readArchive(t, "缓存坏了也要供", arc, err)
	wantEqual(t, "归档里的文件", tarFiles(rows), remotes.oldFiles)
	wantEqual(t, "关掉之后临时目录删干净了", tempArchiveDirs(t), before)

	// 目录在、写不进也一样（Windows 上没有「只读目录」这回事，root 也不受权限位约束：这两种情况下不验）
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		readonly := t.TempDir()
		if err := os.Chmod(readonly, 0o500); err != nil {
			t.Fatalf("把缓存目录改成只读: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(readonly, 0o700) })
		forge.archiveCache = newArchiveCache(readonly, 1<<30, nil)
		arc, err = forge.Archive(context.Background(), "ohpcd-demo/hello", remotes.oldSHA, "", 0)
		wantEqual(t, "只读目录：状态", arc.Cache, "miss")
		readArchive(t, "只读的缓存目录也要供", arc, err)
		entries, err := os.ReadDir(readonly)
		wantNoError(t, "列只读的缓存目录", err)
		wantEqual(t, "只读目录：缓存里什么都没放进去", len(entries), 0)
		wantEqual(t, "只读目录：临时目录删干净了", tempArchiveDirs(t), before)
	}
}

func TestLocalArchiveSkipsVanishedFilesAndRefusesShrunkenOnes(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a.txt")
	if err := os.WriteFile(path, []byte("hello\n"), 0o644); err != nil {
		t.Fatalf("造文件: %v", err)
	}
	info, err := os.Stat(path)
	wantNoError(t, "看文件", err)
	entry := archiveEntry{name: "a.txt", info: info}

	// 遍历之后文件没了：这个条目不进归档，也不出错（头都还没写）
	gone := archiveEntry{name: "gone.txt", info: archiveFakeInfo{mode: 0o644, size: 5}}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	wantNoError(t, "写一个已经没了的文件", writeArchiveFile(tw, filepath.Join(dir, "gone.txt"), archiveHeader(gone)))
	wantNoError(t, "写一个还在的文件", writeArchiveFile(tw, path, archiveHeader(entry)))
	wantNoError(t, "收尾", tw.Close())
	wantNoError(t, "收尾", gz.Close())
	rows := readTarGZ(t, buf.Bytes())
	wantEqual(t, "归档里只有还在的那个", tarNames(rows), []string{"a.txt"})

	// 文件变小了（头里写的大小比实际的多）：出错，detail 以 archive_file_changed 开头——归档里不能留一个缺了尾巴的文件
	bigger := archiveEntry{name: "a.txt", info: archiveFakeInfo{mode: 0o644, size: 50}}
	gz = gzip.NewWriter(io.Discard)
	tw = tar.NewWriter(gz)
	err = writeArchiveFile(tw, path, archiveHeader(bigger))
	archiveCode(t, "文件变小了", err, http.StatusBadGateway, "archive_file_changed")
	wantEqual(t, "原话", err.Error(), "archive_file_changed: 打包时文件变小了（a.txt）")
}

// ── 配置与装配 ────────────────────────────────────────────────

func TestArchiveConfig(t *testing.T) {
	cfg := loadConfigOK(t, nil)
	wantEqual(t, "git_base_url 缺省", cfg.GitBaseURL, "https://atomgit.com")
	wantEqual(t, "archive_cache_max_mb 缺省", cfg.ArchiveCacheMaxMB, 2048)
	wantEqual(t, "archive_cache_dir 缺省（账本文件旁边）", cfg.ArchiveCacheDir,
		filepath.Join(filepath.Dir(cfg.DBPath), "archive-cache"))

	cfg = loadConfigOK(t, map[string]string{
		"OHPCD_WEBHOOK_GIT_BASE_URL":         " https://git.example.test:8443/ ",
		"OHPCD_WEBHOOK_ARCHIVE_CACHE_DIR":    " /srv/cache/ohpcd ",
		"OHPCD_WEBHOOK_ARCHIVE_CACHE_MAX_MB": " 512 ",
	})
	wantEqual(t, "git_base_url（去空白与尾部的斜杠）", cfg.GitBaseURL, "https://git.example.test:8443")
	wantEqual(t, "archive_cache_dir", cfg.ArchiveCacheDir, "/srv/cache/ohpcd")
	wantEqual(t, "archive_cache_max_mb", cfg.ArchiveCacheMaxMB, 512)

	// git 地址由接入层拼 /<owner>/<repo>.git：基址只能是协议 + 主机 + 端口
	for _, bad := range []string{
		"git.example.test", "https://git.example.test/ohpcd", "https://git.example.test/ohpcd-demo/hello.git",
		"https://user:pw@git.example.test", "ssh://git.example.test", "https://git.example.test?x=1",
		"https://git.example.test/#frag", "ftp://git.example.test",
	} {
		wantContains(t, "git_base_url="+bad, loadConfigErr(t,
			map[string]string{"OHPCD_WEBHOOK_GIT_BASE_URL": bad}).Error(), "git_base_url")
	}
	// 设了但为空 = 没设 = 缺省（同别的变量）
	cfg = loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_GIT_BASE_URL": "", "OHPCD_WEBHOOK_ARCHIVE_CACHE_MAX_MB": ""})
	wantEqual(t, "空的 git_base_url", cfg.GitBaseURL, "https://atomgit.com")
	wantEqual(t, "空的 archive_cache_max_mb", cfg.ArchiveCacheMaxMB, 2048)
	// 例外：缓存目录设了但为空 = 关闭缓存（systemd 的 EnvironmentFile 没法取消设置，关掉只能写空值）
	cfg = loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_ARCHIVE_CACHE_DIR": "  "})
	wantEqual(t, "空的 archive_cache_dir", cfg.ArchiveCacheDir, "")

	for _, c := range []struct{ value, want string }{
		{"abc", "archive_cache_max_mb 要是整数"},
		{"-1", "archive_cache_max_mb 不能小于 0"},
		{"1048577", "archive_cache_max_mb 不能大于 1048576"},
	} {
		wantContains(t, "archive_cache_max_mb="+c.value, loadConfigErr(t,
			map[string]string{"OHPCD_WEBHOOK_ARCHIVE_CACHE_MAX_MB": c.value}).Error(), c.want)
	}
	wantEqual(t, "0 = 不缓存", loadConfigOK(t,
		map[string]string{"OHPCD_WEBHOOK_ARCHIVE_CACHE_MAX_MB": "0"}).ArchiveCacheMaxMB, 0)

	// 报错不回显输入值：基址里夹的用户名口令不能进日志
	msg := loadConfigErr(t, map[string]string{
		"OHPCD_WEBHOOK_GIT_BASE_URL":         "https://someone:hunter2@git.example.test",
		"OHPCD_WEBHOOK_ARCHIVE_CACHE_MAX_MB": "not-a-number",
	}).Error()
	for _, secret := range []string{"someone", "hunter2", "not-a-number"} {
		if strings.Contains(msg, secret) {
			t.Fatalf("报错回显了输入值 %q: %s", secret, msg)
		}
	}
}

func TestNewRuntimeWiresTheArchiveSettings(t *testing.T) {
	root := t.TempDir()
	cfg := makeConfig(t, root, map[string]string{"OHPCD_WEBHOOK_FORGE_MODE": "atomgit"})
	rt, err := NewRuntime(cfg)
	if err != nil {
		t.Fatalf("起接入层: %v", err)
	}
	atom := configAtomForge(t, rt)
	wantEqual(t, "git 地址的基址", atom.archiveBase, "https://atomgit.com")
	if atom.archiveCache == nil {
		t.Fatal("缺省应当开着按提交号缓存")
	}
	wantEqual(t, "缓存目录缺省在账本文件旁边", atom.archiveCache.dir, filepath.Join(root, "archive-cache"))
	wantEqual(t, "缓存上限缺省", atom.archiveCache.max, int64(2048)<<20)
	rt.Stop()

	// 目录或上限（0）任意一个关着就不缓存；目录与上限都按配置来
	for _, c := range []struct {
		what string
		env  map[string]string
	}{
		{"目录为空", map[string]string{"OHPCD_WEBHOOK_ARCHIVE_CACHE_DIR": ""}},
		{"上限为 0", map[string]string{"OHPCD_WEBHOOK_ARCHIVE_CACHE_MAX_MB": "0"}},
	} {
		rt, err = NewRuntime(makeConfig(t, t.TempDir(), with(c.env, "OHPCD_WEBHOOK_FORGE_MODE", "atomgit")))
		wantNoError(t, c.what+"：起接入层", err)
		if configAtomForge(t, rt).archiveCache != nil {
			t.Fatalf("%s：缓存应当是关着的", c.what)
		}
		rt.Stop()
	}
	rt, err = NewRuntime(makeConfig(t, t.TempDir(), map[string]string{
		"OHPCD_WEBHOOK_FORGE_MODE": "atomgit", "OHPCD_WEBHOOK_GIT_BASE_URL": "https://git.example.test/",
		"OHPCD_WEBHOOK_ARCHIVE_CACHE_DIR": filepath.Join(root, "elsewhere"), "OHPCD_WEBHOOK_ARCHIVE_CACHE_MAX_MB": "7",
	}))
	wantNoError(t, "改了配置：起接入层", err)
	atom = configAtomForge(t, rt)
	wantEqual(t, "改过的基址", atom.archiveBase, "https://git.example.test")
	wantEqual(t, "改过的缓存目录", atom.archiveCache.dir, filepath.Join(root, "elsewhere"))
	wantEqual(t, "改过的上限", atom.archiveCache.max, int64(7)<<20)
	rt.Stop()

	// 本地目录模式没有 git 那一套
	rt, err = NewRuntime(makeConfig(t, t.TempDir(), nil))
	wantNoError(t, "本地目录模式：起接入层", err)
	if _, ok := rt.forge.(*LocalForge); !ok {
		t.Fatalf("本地目录模式的适配器不对: %T", rt.forge)
	}
	rt.Stop()
}

// 取源码包的 git 地址是 http 时，不让 git 跟随重定向（见 buildArchive）：配置项接在 http.extraHeader 之后；
// 没有令牌时就是第 0 项。原来那项（令牌）原样保留。
func TestNoGitRedirectsAppendsItsSettingAfterTheTokenHeader(t *testing.T) {
	has := func(env []string, kv string) bool {
		for _, v := range env {
			if v == kv {
				return true
			}
		}
		return false
	}
	home := t.TempDir()
	withToken := noGitRedirects(archiveGitEnvHeader(home, "Authorization: Basic "+
		base64.StdEncoding.EncodeToString([]byte("oauth2:test-token"))))
	for _, kv := range []string{"GIT_CONFIG_COUNT=2", "GIT_CONFIG_KEY_0=http.extraHeader",
		"GIT_CONFIG_VALUE_0=Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte("oauth2:test-token")),
		"GIT_CONFIG_KEY_1=http.followRedirects", "GIT_CONFIG_VALUE_1=false"} {
		wantBool(t, "带令牌的环境里有 "+kv, has(withToken, kv), true)
	}
	withoutToken := noGitRedirects(archiveGitEnvHeader(home, ""))
	for _, kv := range []string{"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=http.followRedirects", "GIT_CONFIG_VALUE_0=false"} {
		wantBool(t, "不带令牌的环境里有 "+kv, has(withoutToken, kv), true)
	}
	wantBool(t, "不带令牌时没有多余的配置项", has(withoutToken, "GIT_CONFIG_KEY_1=http.followRedirects"), false)
}
