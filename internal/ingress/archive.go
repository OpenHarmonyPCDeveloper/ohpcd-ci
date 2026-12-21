package ingress

// 按提交取源码包：GET /v1/repos/archive 与它背后的 Forge.Archive。
//
// Runner 不直接连托管平台：工位上的作业要用仓库源码时，控制面按任务向接入层要一个 tar.gz，解开就是仓库根目录。
// 归档的约定（Runner 与控制面都按它来）：仓库根在归档的顶层（没有 <仓库>-<分支>/ 这一层外层目录）、
// 不含 .git、保留文件的可执行位与符号链接。
//
// 两种模式各有各的做法：
//   - 本地目录模式：仓库就是一个目录树，没有提交的概念——把目录现打成 tar.gz，跳过 .git；sha / ref / pr 不参与。
//   - AtomGit 模式：平台的 v5 接口没有归档接口，网页上的归档地址只认分支 / 标签名、不认提交号；git 协议可以按
//     提交号浅取。所以先确认仓库与提交都在，再 git fetch --depth=1 到一个临时裸库，用 git archive 打包，
//     并按提交号缓存。合并请求的提交可能在 fork 上：带了 pr 时先问平台这个合并请求的头提交在哪个仓库。
//
// 两条规矩贯穿全文件：
//   - 应答头写出之前先把可能出错的事做完（参数校验、仓库 / 提交检查、取回与打包），出了错还来得及回 JSON 的
//     错误应答；头写出去之后只剩「把文件内容抄给对端」。所以归档先落到文件上：AtomGit 模式是取回时打的包，
//     本地目录模式是先遍历一遍、再写到临时文件（边遍历边往响应里写的话，遍历到一半出错时应答头已经收不回来了），
//     顺带得到准确的 Content-Length。
//   - 平台令牌只经 GIT_CONFIG_* 环境变量交给 git，绝不进命令行参数（命令行在 ps / 审计日志里谁都看得见）；
//     也不跟着查询串里的仓库名走——AtomGit 模式下只认账本里出现过的仓库，fork 的名字只信平台接口给的。

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

// ── 类型 ──────────────────────────────────────────────────────

// Archive：取回的源码包。
type Archive struct {
	Body  io.ReadCloser // tar.gz；调用方负责 Close
	Size  int64         // Body 的字节数（这些取法都是先落文件，所以总是已知的）
	SHA   string        // 归档对应的提交号：完整、小写
	Cache string        // hit | miss | disabled：按提交号缓存的命中情况
}

// archiveError：取源码包这条路上自己认得出的错。Status 是要回的状态码；Code 是 detail 开头那个稳定的英文短语
// （调用方按它判断，措辞不变）；Why 是后面的说明——只放接入层自己写的说明。
// Log 是上游（git）报错的原文：只写进服务端日志（见 Runtime.writeArchiveError），不回给调用方；
// 空 = 这一条不涉及上游的报错。
type archiveError struct {
	Status     int
	Code, Why  string
	Log        string // 上游报错的原文，只写日志
	RetryAfter string // 只在回 429 时用：给调用方的 Retry-After；空 = 不给
}

func (e *archiveError) Error() string { return e.Code + ": " + e.Why }

func archiveTooLarge(repo string) error {
	return &archiveError{
		Status: http.StatusBadGateway, Code: "archive_too_large",
		Why: fmt.Sprintf("仓库 %s 未压缩的文件总大小超过上限（%d 字节）", repo, maxArchiveBytes),
	}
}

const (
	archiveConcurrency    = 2                     // 进程内同时进行的 git 取回最多这么多个（每个都要起子进程、占临时盘）
	defaultArchiveGitBase = "https://atomgit.com" // OHPCD_WEBHOOK_GIT_BASE_URL 没配时 git 地址的基址
	prHeadTTL             = time.Minute           // 平台说的「这个合并请求的头提交在哪个仓库」管多久
	prHeadMax             = 4096                  // 上面这项最多记多少个合并请求
	stalePartAge          = time.Hour             // 缓存目录里进程被杀时留下的 .part，放了这么久就清
	archiveKillGrace      = 5 * time.Second       // git 被杀之后，它拉起来的子进程还占着输出管道时最多再等这么久
)

var (
	archiveTimeout        = 10 * time.Minute // AtomGit 模式下一次取回 + 打包的总时限（含等并发闸的时间）
	maxArchiveBytes int64 = 1 << 30          // 一个源码包里未压缩的文件总大小的上限。var 而不是 const：测试里调小它

	// archiveGate：git 取回的并发闸（带缓冲的 channel 当信号量）
	archiveGate = make(chan struct{}, archiveConcurrency)

	anySHARe  = regexp.MustCompile(`^[0-9a-fA-F]{7,64}$`)                   // 本地目录模式：提交号只是个标识
	fullSHARe = regexp.MustCompile(`^[0-9a-fA-F]{40}(?:[0-9a-fA-F]{24})?$`) // AtomGit 模式：git 只按完整提交号取
)

// ── HTTP ──────────────────────────────────────────────────────

// repoArchive：GET /v1/repos/archive?repo=<owner/name>&sha=<提交号>[&ref=<ref>][&pr=<合并请求编号>][&provider=<平台>]
// ——按提交取源码包。先鉴权、后看查询串（同手动触发入口的两条）。provider 是仓库所在的平台（不给 = 按账本里这个仓库
// 最近一次投递的平台）：它决定用哪个平台的接口确认仓库与提交、从哪个地址 git 取。
// 错误：401 鉴权；422 查询参数不合规矩（repo / sha 没给、长度或字符不对，pr 不是正整数，provider 不合规）；
// 400 repo 不是 owner/name；404 仓库不存在（AtomGit 模式：含账本里没出现过的仓库）、合并请求不存在、提交不存在；
// 429 平台限流（平台给了 Retry-After 就透传）；503 本机没有 git；502 其余上游出错——detail 是固定的错误码
// （forge_error / control_error / …，见 upstreamCode；git 自己出的错是「git_xxx_failed: 」加固定说明），上游的报错原文
// 只写进服务端日志。
func (r *Runtime) repoArchive(w http.ResponseWriter, req *http.Request, _ []string) {
	if !r.requireAdmin(w, req) {
		return
	}
	repo, ok := queryStr(w, req, "repo", true, 3, 200)
	if !ok {
		return
	}
	sha, ok := queryStr(w, req, "sha", true, 7, 64)
	if !ok {
		return
	}
	ref, ok := queryStr(w, req, "ref", false, 0, 200)
	if !ok {
		return
	}
	pr, ok := queryPositiveInt(w, req, "pr")
	if !ok {
		return
	}
	provider, ok := queryProvider(w, req)
	if !ok {
		return
	}
	atomgit := r.cfg.ForgeMode != "local"
	pattern := anySHARe
	if atomgit {
		pattern = fullSHARe // git 按提交号浅取只认完整提交号（缩写的取不到）
	}
	if !pattern.MatchString(sha) {
		writeProblems(w, []problem{{
			Type: "string_pattern_mismatch", Loc: []any{"query", "sha"},
			Msg:   "String should match pattern '" + pattern.String() + "'",
			Input: sha, Ctx: newOD("pattern", pattern.String()),
		}})
		return
	}
	if !archiveRepoNameOK(repo, atomgit) {
		writeError(w, http.StatusBadRequest, "repo 要写成 owner/name")
		return
	}
	// 平台：给了就用给的（没启用 → 400）；没给先按账本里这个提交号在哪个平台上跑过，再按这个仓库最近一次投递的平台
	provider, err := r.engine.providerForCommit(provider, repo, sha)
	if err != nil {
		r.writeEngineError(w, err)
		return
	}
	if atomgit && !r.repoRegistered(provider, repo) {
		writeError(w, http.StatusNotFound, "repo not found")
		return
	}
	if pyStrip(ref) == "" {
		ref = "" // 空白等于没给
	}
	arc, err := r.forgeFor(provider).Archive(req.Context(), repo, strings.ToLower(sha), pyStrip(ref), pr)
	if err != nil {
		r.writeArchiveError(w, err)
		return
	}
	defer arc.Body.Close()

	head := w.Header()
	head.Set("Content-Type", "application/gzip")
	head.Set("Content-Disposition", archiveDisposition(repo, arc.SHA))
	head.Set("X-Ohpcd-Archive-Sha", arc.SHA)
	head.Set("Cache-Control", "no-store")
	head.Set("X-Ohpcd-Archive-Cache", arc.Cache)
	head.Set("Content-Length", strconv.FormatInt(arc.Size, 10))
	fields := []any{"platform", r.store.platform(provider), "repo", pyRepr(repo), "sha", arc.SHA, "ref", pyRepr(ref), "cache", arc.Cache, "bytes", arc.Size}
	if pr > 0 {
		fields = append(fields, "pr", pr)
	}
	r.log.Info("按提交取源码包", fields...)
	w.WriteHeader(http.StatusOK)
	// 应答头已经写出去了：从这里起再出错（对端断开、读文件失败）只能让连接中断，回不了 JSON 的错误应答
	_, _ = io.Copy(w, arc.Body)
}

// queryPositiveInt：可选的查询参数，给了就得是正整数（合并请求编号）；没给 / 空白 → 0。不合规矩的已经回过 422。
func queryPositiveInt(w http.ResponseWriter, req *http.Request, name string) (int64, bool) {
	raw, present := queryParam(req.URL.RawQuery, name)
	if !present || pyStrip(raw) == "" {
		return 0, true
	}
	at := []any{"query", name}
	n, err := strconv.ParseInt(pyStrip(raw), 10, 64)
	if err != nil {
		writeProblems(w, []problem{{
			Type: "int_parsing", Loc: at,
			Msg: "Input should be a valid integer, unable to parse string as an integer", Input: raw,
		}})
		return 0, false
	}
	if n < 1 {
		writeProblems(w, []problem{{
			Type: "greater_than_equal", Loc: at,
			Msg: "Input should be greater than or equal to 1", Input: n, Ctx: newOD("ge", 1),
		}})
		return 0, false
	}
	return n, true
}

// archiveRepoNameOK：repo 的形状。两种模式都要求带 /（同取工作流文件那条：没有斜杠是调用方的参数不对）。
// AtomGit 模式还要把 owner / 仓库名拼进平台接口的路径和 git 地址，所以必须恰好是 owner/name 两段普通目录名。
// 本地目录模式后面的路（越界护栏）由 LocalForge 自己把关。
func archiveRepoNameOK(repo string, atomgit bool) bool {
	if !atomgit {
		return strings.Contains(repo, "/")
	}
	_, _, ok := plainRepoName(repo)
	return ok
}

// repoRegistered：AtomGit 模式下取源码包、换限时下载地址只认账本里出现过的仓库（收过事件 / 被手动触发过的，
// 见 Store.RepoSeen）。查询串 / 请求体里的仓库名是调用方给的：要是谁都写得，拿着这两个接口就能让接入层带着平台令牌
// 去任意仓库取代码、或者换出能下载私有仓库源码的地址。
// 账本里没有的与平台上不存在的回同一句 404——不告诉调用方平台上有没有哪个仓库。
// 按平台算：在 AtomGit 上登记过的仓库，不能借这个接口去 GitHub 上取同名仓库的代码。
func (r *Runtime) repoRegistered(provider, repo string) bool {
	if r.store == nil {
		return false
	}
	seen, err := r.store.RepoSeen(provider, repo)
	if err != nil {
		panic(err)
	}
	if !seen {
		r.log.Info("取源码包 / 换限时下载地址被拒：仓库不在这个平台的账本里", "platform", r.store.platform(provider), "repo", pyRepr(trunc(repo, 200)))
	}
	return seen
}

// archiveDisposition：Content-Disposition 的值，形如 attachment; filename="hello-0123456789ab.tar.gz"
// （仓库名 + 完整提交号的前 12 位）。仓库名取自查询串，不能让它折断响应头：引号与反斜杠按 HTTP 引号串的写法
// 转义，其余放不进响应头的字符（控制字符、非 ASCII）换成 _。
func archiveDisposition(repo, sha string) string {
	name := repo
	if i := strings.LastIndex(repo, "/"); i >= 0 { // owner/name 的 name；本地目录模式下 repo 可能更深，取最后一段
		name = repo[i+1:]
	}
	var b strings.Builder
	b.WriteString(`attachment; filename="`)
	for _, c := range name {
		switch {
		case c == '"' || c == '\\':
			b.WriteByte('\\')
			b.WriteRune(c)
		case c < 0x20 || c >= 0x7f:
			b.WriteByte('_')
		default:
			b.WriteRune(c)
		}
	}
	b.WriteByte('-')
	b.WriteString(trunc(sha, 12))
	b.WriteString(`.tar.gz"`)
	return b.String()
}

// writeArchiveError：Forge.Archive 的错 → 应答。notFoundError / archiveError 各按自己的状态码与文案；
// 平台限流回 429（平台给了 Retry-After 就透传）；其余同手动触发接口（writeEngineError：400 / 502 / 500）。
// archiveError 带着上游（git）报错原文时，原文只写进服务端日志，应答里只有错误码与接入层自己的说明
// 调用方已经断开（ctx 被取消）时什么都不写——写了也没人收。
func (r *Runtime) writeArchiveError(w http.ResponseWriter, err error) {
	var ae *archiveError
	var nf *notFoundError
	var rl *rateLimited
	var fe *ForgeError
	switch {
	case errors.Is(err, context.Canceled):
		return
	case errors.As(err, &ae):
		if ae.RetryAfter != "" {
			w.Header().Set("Retry-After", ae.RetryAfter)
		}
		if ae.Log != "" {
			r.logUpstream("取源码包：git 出错", "code", ae.Code, "error", ae.Log)
		}
		writeError(w, ae.Status, trunc(ae.Error(), 300))
	case errors.As(err, &nf):
		writeError(w, http.StatusNotFound, nf.Why)
	case errors.As(err, &rl):
		w.Header().Set("Retry-After", rl.RetryAfter)
		writeError(w, http.StatusTooManyRequests, trunc(classOf(err)+": "+err.Error(), 300))
	case errors.As(err, &fe) && fe.Status == http.StatusTooManyRequests:
		writeError(w, http.StatusTooManyRequests, trunc(classOf(err)+": "+err.Error(), 300))
	default:
		r.writeEngineError(w, err)
	}
}

// cleanRetryAfter：平台的 Retry-After 透传给调用方之前看一眼：只认「秒数」或 HTTP 日期两种写法，别的不透传。
func cleanRetryAfter(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return ""
	}
	if n, err := strconv.Atoi(v); err == nil && n >= 0 {
		return v
	}
	if _, err := http.ParseTime(v); err == nil {
		return v
	}
	return ""
}

// ── 本地目录模式 ──────────────────────────────────────────────

// archiveEntry：归档里的一个条目（本地目录模式）。
type archiveEntry struct {
	name string      // 归档里的名字：相对仓库目录，/ 分隔，目录带尾斜杠
	info fs.FileInfo // 不跟着符号链接看的文件信息（权限位、修改时间、大小）
	link string      // 符号链接的目标；其余类型为空
}

// Archive：仓库目录现打成一个 tar.gz。sha / ref / pr 都不参与——目录里只有一份检出，没有「哪个提交」可挑
// （模拟的合并请求，头提交也在这个目录里）；SHA 就是请求里那个提交号的小写形式。
func (f *LocalForge) Archive(ctx context.Context, repo, sha, _ string, _ int64) (*Archive, error) {
	dir, err := f.repoDir(repo)
	if err != nil {
		return nil, err
	}
	if !isDir(dir) {
		return nil, &notFoundError{"repo not found"}
	}
	entries, total, err := collectArchive(ctx, dir)
	if err != nil {
		return nil, err
	}
	if total > maxArchiveBytes {
		return nil, archiveTooLarge(repo)
	}
	file, err := writeArchive(ctx, dir, entries)
	if err != nil {
		return nil, err
	}
	return &Archive{Body: file, Size: file.size, SHA: strings.ToLower(sha), Cache: "disabled"}, nil
}

// collectArchive：遍历仓库目录，收集要进归档的条目与未压缩的文件总大小。条目按路径的字典序（filepath.WalkDir
// 的顺序就是它）。三样东西不进归档：
//   - 名为 .git 的条目——目录连同里面的全部内容、工作树里的 .git 文件都算；
//   - 套接字 / 管道 / 设备这类既不是常规文件、也不是目录或符号链接的；
//   - 仓库根目录自己——归档的顶层就是仓库根，没有外层目录。
//
// 符号链接按符号链接收，不跟过去看它指着什么（指向目录外的也一样，归档里只有那条链接本身）。
func collectArchive(ctx context.Context, dir string) ([]archiveEntry, int64, error) {
	var entries []archiveEntry
	var total int64
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		rel, rerr := filepath.Rel(dir, path)
		if err != nil {
			if rerr == nil && rel != "." && errors.Is(err, fs.ErrNotExist) {
				return nil // 遍历到一半没了的东西不进归档；仓库根目录没了则算出错
			}
			return &OSError{err}
		}
		if rel == "." {
			return nil
		}
		if d.Name() == ".git" {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return &OSError{err}
		}
		name := filepath.ToSlash(rel)
		switch {
		case d.IsDir():
			entries = append(entries, archiveEntry{name: name + "/", info: info})
		case d.Type()&fs.ModeSymlink != 0:
			target, err := os.Readlink(path)
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					return nil
				}
				return &OSError{err}
			}
			entries = append(entries, archiveEntry{name: name, info: info, link: target})
		case d.Type().IsRegular():
			total += info.Size()
			entries = append(entries, archiveEntry{name: name, info: info})
		}
		return nil
	})
	return entries, total, err
}

// archiveHeader：归档里的一个条目写成 tar 头。只带路径、类型、权限位、大小、修改时间——用户 / 组、访问时间
// 这些不带，同一份目录每次打出来的字节才完全一样。目录一律 0755；文件保留自己的权限位（可执行位在内）；
// 符号链接只记目标。修改时间用文件自己的、向下取整到整秒（tar 只记整秒；不取整的话 Go 的写入端会四舍五入，
// 可能比文件自己的修改时间晚一秒）。
func archiveHeader(e archiveEntry) *tar.Header {
	hdr := &tar.Header{Name: e.name, ModTime: e.info.ModTime().Truncate(time.Second)}
	switch {
	case e.link != "":
		hdr.Typeflag, hdr.Mode, hdr.Linkname = tar.TypeSymlink, 0o777, e.link
	case e.info.IsDir():
		hdr.Typeflag, hdr.Mode = tar.TypeDir, 0o755
	default:
		hdr.Typeflag, hdr.Mode = tar.TypeReg, int64(e.info.Mode().Perm())
		hdr.Size = e.info.Size()
	}
	return hdr
}

// writeArchive：把条目写成一个 tar.gz 临时文件（见 tarGzip），给回从头读的句柄；Close 时删掉临时文件。
func writeArchive(ctx context.Context, dir string, entries []archiveEntry) (*archiveFile, error) {
	tmp, err := os.CreateTemp("", "ohpcd-archive-*.tar.gz")
	if err != nil {
		return nil, &OSError{err}
	}
	file := &archiveFile{f: tmp, path: tmp.Name(), own: true}
	fail := func(err error) (*archiveFile, error) {
		_ = file.Close()
		return nil, err
	}
	if err := tarGzip(ctx, tmp, dir, entries); err != nil {
		return fail(err)
	}
	info, err := tmp.Stat()
	if err != nil {
		return fail(&OSError{err})
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return fail(&OSError{err})
	}
	file.size = info.Size()
	return file, nil
}

// tarGzip：条目依次写进 w（tar 外面再包一层 gzip）。gzip 头不带文件名与时间：同一份目录每次打出来的字节
// 完全一样，便于测试与比对。
func tarGzip(ctx context.Context, w io.Writer, dir string, entries []archiveEntry) error {
	gz := gzip.NewWriter(w)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr := archiveHeader(e)
		if hdr.Typeflag == tar.TypeReg {
			if err := writeArchiveFile(tw, filepath.Join(dir, filepath.FromSlash(e.name)), hdr); err != nil {
				return err
			}
			continue
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return &OSError{err}
		}
	}
	if err := tw.Close(); err != nil {
		return &OSError{err}
	}
	if err := gz.Close(); err != nil {
		return &OSError{err}
	}
	return nil
}

// writeArchiveFile：一个常规文件：先打开，再写 tar 头、抄内容。打开时文件已经没了（遍历之后被删）就跳过这个条目——
// 头还没写，归档里不会留下一个空壳。内容正好写 size 字节（头里写的就是这个数）；不够数（文件变小了）算出错——
// 归档里不能留一个缺了尾巴的文件。
func writeArchiveFile(tw *tar.Writer, path string, hdr *tar.Header) error {
	fh, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return &OSError{err}
	}
	defer fh.Close()
	if err := tw.WriteHeader(hdr); err != nil {
		return &OSError{err}
	}
	n, err := io.CopyN(tw, fh, hdr.Size)
	if err != nil && err != io.EOF {
		return &OSError{err}
	}
	if n < hdr.Size {
		return &archiveError{Status: http.StatusBadGateway, Code: "archive_file_changed",
			Why: "打包时文件变小了（" + filepath.Base(path) + "）"}
	}
	return nil
}

// ── 归档文件 ──────────────────────────────────────────────────

// archiveFile：已经写好的归档文件。dir 非空 = 取回时自建的临时目录（Close 时整个删掉）；
// own = 自己建的临时文件（Close 时删掉）。缓存里的文件两项都没有：Close 只关句柄。
type archiveFile struct {
	f    *os.File
	size int64
	path string
	dir  string
	own  bool
}

// openArchiveFile：打开一个现成的归档文件（缓存里的）。
func openArchiveFile(path, dir string) (*archiveFile, error) {
	fh, err := os.Open(path)
	if err != nil {
		return nil, &OSError{err}
	}
	info, err := fh.Stat()
	if err != nil {
		_ = fh.Close()
		return nil, &OSError{err}
	}
	return &archiveFile{f: fh, path: path, dir: dir, size: info.Size()}, nil
}

// open：还没打开就打开。取回来的文件要先决定进不进缓存、挪完了再打开——Windows 上打开着的文件挪不动。
func (a *archiveFile) open() error {
	if a.f != nil {
		return nil
	}
	fh, err := os.Open(a.path)
	if err != nil {
		return &OSError{err}
	}
	info, err := fh.Stat()
	if err != nil {
		_ = fh.Close()
		return &OSError{err}
	}
	a.f, a.size = fh, info.Size()
	return nil
}

func (a *archiveFile) Read(p []byte) (int, error) {
	if a.f == nil {
		return 0, fs.ErrClosed
	}
	return a.f.Read(p)
}

func (a *archiveFile) Close() error {
	var err error
	if a.f != nil {
		err = a.f.Close() // 先关句柄再删：Windows 上打开着的文件删不掉
	}
	if a.dir != "" {
		if rmErr := os.RemoveAll(a.dir); rmErr != nil && err == nil {
			err = rmErr
		}
	}
	if a.own {
		if rmErr := os.Remove(a.path); rmErr != nil && err == nil {
			err = rmErr
		}
	}
	return err
}

// ── AtomGit 模式 ──────────────────────────────────────────────

// archiveHook：每条 git 命令启动之前的一次回调（测试用它数次数、看参数与环境）。
type archiveHook func(*exec.Cmd)

// Archive：AtomGit 模式的取源码包，分三步：先用平台接口确认仓库（或合并请求）与提交都在 → git 按提交号浅取
// 并打包（fetchArchive）→ 按提交号缓存。ref 不参与（ AtomGit 上定位提交只靠提交号）。
func (f *AtomGitForge) Archive(ctx context.Context, repo, sha, _ string, pr int64) (*Archive, error) {
	sha = strings.ToLower(sha)
	lookup, exists, pull := f.archiveLookup, f.archiveExists, f.archivePull
	if lookup == nil {
		lookup = f.RepoLookup
	}
	if exists == nil {
		exists = f.CommitExists
	}
	if pull == nil {
		pull = f.pullHead
	}

	// 提交在哪个仓库：带了合并请求编号的问平台（fork 上的合并请求，提交在 fork 里）；没带的就从 repo 取。
	// 不存在的回 404；平台限流 / 出错原样往上抛。
	headRepo := repo
	if pr > 0 {
		found, err := pull(ctx, repo, pr)
		if err != nil {
			return nil, err
		}
		headRepo = found
	} else {
		info, err := lookup(ctx, repo)
		if err != nil {
			return nil, err
		}
		if info == nil {
			return nil, &notFoundError{"repo not found"}
		}
	}
	ok, err := exists(ctx, headRepo, sha)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, &notFoundError{"commit not found"}
	}

	// 取回与打包受一个总时限控制（含等并发闸的时间）
	ctx, cancel := context.WithTimeout(ctx, archiveTimeout)
	defer cancel()
	fetch := func(ctx context.Context) (*archiveFile, error) {
		return f.fetchArchive(ctx, headRepo, sha)
	}
	var file *archiveFile
	state := "miss"
	if f.archiveCache == nil {
		state = "disabled"
		if file, err = fetch(ctx); err != nil {
			return nil, err
		}
	} else if file, state, err = f.archiveCache.get(ctx, archiveCacheKey(repo, sha), fetch); err != nil {
		return nil, err
	}
	if err := file.open(); err != nil {
		_ = file.Close()
		return nil, err
	}
	return &Archive{Body: file, Size: file.size, SHA: sha, Cache: state}, nil
}

// PullRequestHead：一个合并请求的头提交所在的仓库（平台接口里 head.repo.full_name）：本仓的合并请求就是仓库
// 自己，fork 上的是那个 fork。合并请求不存在（或令牌无权看）、返回里取不到这个字段 → 404 的 archiveError，
// detail 以 pull_request_not_found 开头。fork 的名字只信这里给的，并且必须仍是 owner/name 两段普通目录名。
// 单条接口的返回形状尚未在平台上核实：按列表接口实测到的字段解析。
func (f *AtomGitForge) PullRequestHead(ctx context.Context, repo string, number int64) (string, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return "", err
	}
	resp, err := f.request(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/%s/pulls/%d", owner, name, number), nil, nil)
	if err != nil {
		return "", err
	}
	data, err := readJSON(resp, fmt.Sprintf("查合并请求 #%d", number))
	if err != nil {
		return "", err
	}
	missing := func(why string) error {
		return &archiveError{Status: http.StatusNotFound, Code: "pull_request_not_found",
			Why: fmt.Sprintf("合并请求 #%d %s", number, why)}
	}
	if data == nil {
		return "", missing("不存在或无权查看")
	}
	// 只认字符串：字段缺了 / 是 null / 换成了别的类型都算「没给」（pyStr 会把 None 写成 "None"，这里不能用它）
	head, _ := obj(obj(obj(data)["head"])["repo"])["full_name"].(string)
	head = pyStrip(head)
	if head == "" {
		return "", missing("的头提交在哪个仓库，平台接口没有给")
	}
	if !strings.EqualFold(head, repo) {
		if _, _, ok := plainRepoName(head); !ok {
			return "", missing("的头提交所在仓库的名字不是 owner/name")
		}
		return head, nil
	}
	return repo, nil // 本仓的合并请求：按请求里的写法（它已经过了登记检查）
}

// pullHead：PullRequestHead 加一层按合并请求编号的短期缓存（prHeadCache）。
func (f *AtomGitForge) pullHead(ctx context.Context, repo string, pr int64) (string, error) {
	key := strings.ToLower(repo) + "\x00" + strconv.FormatInt(pr, 10)
	if head, ok := f.prHeads.get(key); ok {
		return head, nil
	}
	head, err := f.PullRequestHead(ctx, repo, pr)
	if err != nil {
		return "", err
	}
	f.prHeads.put(key, head)
	return head, nil
}

// prHeadCache：平台说的「这个合并请求的头提交在哪个仓库」的短期缓存。每个作业取源码都要知道这一项，同一个
// 合并请求的多个矩阵作业前后脚就到——不缓存的话每个作业都去问平台一次，白占限流额度。
// 只记查到的；没查到、平台出错都不记（下一次照常去问）。
type prHeadCache struct {
	mu      sync.Mutex
	entries map[string]prHeadEntry
}

type prHeadEntry struct {
	head string
	at   time.Time
}

func (c *prHeadCache) get(key string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok || time.Since(e.at) > prHeadTTL {
		return "", false
	}
	return e.head, true
}

func (c *prHeadCache) put(key, head string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= prHeadMax {
		// 满了：先把过期的清掉，还满就全清（都只管一分钟的短期缓存，丢了再去问就是）
		for k, e := range c.entries {
			if time.Since(e.at) > prHeadTTL {
				delete(c.entries, k)
			}
		}
		if len(c.entries) >= prHeadMax {
			c.entries = nil
		}
	}
	if c.entries == nil {
		c.entries = map[string]prHeadEntry{}
	}
	c.entries[key] = prHeadEntry{head: head, at: time.Now()}
}

// fetchArchive：从一个仓库按提交号浅取并打包。返回的文件还没打开（见 archiveFile.open），在自建的临时目录里，
// Close 时整个目录删掉；出错时临时目录在这里就删。
func (f *AtomGitForge) fetchArchive(ctx context.Context, repo, sha string) (*archiveFile, error) {
	// 并发闸：同时进行的取回最多 archiveConcurrency 个。等不到就按取消处理——调用方不等了，取回来也没人要
	select {
	case archiveGate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctxArchiveErr(ctx)
	}
	defer func() { <-archiveGate }()

	gitPath, err := exec.LookPath(orString(f.archiveGit, "git"))
	if err != nil {
		return nil, &archiveError{Status: http.StatusServiceUnavailable, Code: "git_missing",
			Why: "本机找不到 git 可执行文件（按提交取源码要用它）"}
	}
	owner, name, ok := plainRepoName(repo)
	if !ok {
		return nil, &ForgeError{0, "仓库名要写成 owner/name，得到 " + pyRepr(repo)}
	}
	remote := archiveRemote(f.archiveBase, owner, name)
	dir, err := os.MkdirTemp("", "ohpcd-archive-")
	if err != nil {
		return nil, &OSError{err}
	}
	file, err := buildArchive(ctx, f, gitPath, dir, remote, repo, sha)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	return file, nil
}

// buildArchive：临时目录里的一串 git 命令：建裸库 → 按提交号浅取 → 核对提交号 → 算大小 → 打包。
// 哪一步出的错就带哪个稳定的短语（git_init_failed / git_fetch_failed / git_archive_failed …）。
func buildArchive(ctx context.Context, f *AtomGitForge, gitPath, dir, remote, repo, sha string) (*archiveFile, error) {
	bare := filepath.Join(dir, "repo.git")
	home := filepath.Join(dir, "home")
	if err := os.MkdirAll(home, 0o700); err != nil {
		return nil, &OSError{err}
	}
	env := archiveGitEnvHeader(home, f.gitHeader())
	if u, err := url.Parse(remote); err == nil && u.Scheme == "http" {
		// 明文的 git 地址：路上的任何人都能插一个重定向，而 git 的第一次请求默认会跟着走，带着 http.extraHeader 里的
		// 令牌。这种地址下不让 git 跟随重定向。https 下平台自己的重定向（仓库改名）照常跟随——那样的重定向只能来自
		// 平台自己，令牌本来就是它发的
		env = noGitRedirects(env)
	}
	git := func(where, code string, args ...string) (string, error) {
		return f.runGit(ctx, gitPath, env, where, code, args...)
	}
	if _, err := git("", "git_init_failed", "init", "--quiet", "--bare", bare); err != nil {
		return nil, err
	}
	// 提交号直接写给 fetch：取回来的只有这个提交（浅取，不带历史，也不带分支 / 标签）
	if _, err := git(bare, "git_fetch_failed", "fetch", "--quiet", "--no-tags", "--depth=1", remote, sha); err != nil {
		return nil, err
	}
	// 核对：裸库里现在有这个提交，而且就是它（取回来别的东西、什么都没取回来，都在这一步露出来）
	full, err := git(bare, "git_archive_failed", "rev-parse", "--verify", sha+"^{commit}")
	if err != nil {
		return nil, err
	}
	if full != sha {
		return nil, &archiveError{Status: http.StatusBadGateway, Code: "git_archive_failed",
			Why: "按提交号 " + sha + " 取回的不是这个提交"}
	}
	total, err := f.treeSize(ctx, gitPath, env, bare, full)
	if err != nil {
		return nil, err
	}
	if total > maxArchiveBytes {
		return nil, archiveTooLarge(repo)
	}
	out := filepath.Join(dir, "archive.tar.gz")
	if _, err := git(bare, "git_archive_failed", "archive", "--format=tar.gz", "--output="+out, full); err != nil {
		return nil, err
	}
	// 裸库与临时 HOME 用不着了：归档留下，其余现在就删（浅取下来的对象可能不小，等不到调用方 Close）
	_ = os.RemoveAll(bare)
	_ = os.RemoveAll(home)
	info, err := os.Stat(out)
	if err != nil {
		return nil, &OSError{err}
	}
	return &archiveFile{path: out, dir: dir, size: info.Size()}, nil
}

// gitBasicUser：AtomGit 与 GitCode 的 git 接口做基本认证时用的登录名。两个平台的 git 接口只接受基本认证，
// 不接受 Bearer（实测 Bearer 回 401）；登录名为空串、oauth2、
// token、令牌的真实登录名四种写法两个平台都接受，这里用固定的 oauth2——不必另外去查令牌对应的登录名。
// 平台的接口地址（api.atomgit.com、api.gitcode.com）仍然用 Bearer，见 AtomGitForge.request。
const gitBasicUser = "oauth2"

// basicAuthHeader：git 的 http.extraHeader 用的基本认证头「Authorization: Basic base64(登录名:令牌)」。
func basicAuthHeader(user, token string) string {
	return "Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+token))
}

// archiveGitEnv：git 子进程的环境变量；令牌按基本认证交给 git（登录名见 gitBasicUser）。
func archiveGitEnv(home, token string) []string {
	header := ""
	if token != "" {
		header = basicAuthHeader(gitBasicUser, token)
	}
	return archiveGitEnvHeader(home, header)
}

// gitHeader：git 取源码包时 http.extraHeader 的值（空 = 不带）。没另外指定就是基本认证的
// 「oauth2:<平台令牌>」；GitHub 是基本认证的「x-access-token:<令牌>」（见 NewGitHubForge）。
func (f *AtomGitForge) gitHeader() string {
	if f.gitAuth != "" {
		return f.gitAuth
	}
	if f.token == "" {
		return ""
	}
	return basicAuthHeader(gitBasicUser, f.token)
}

// archiveGitEnvHeader：同 archiveGitEnv，带的是给定的 http.extraHeader 的值（空 = 不带）。
//   - 令牌只走 GIT_CONFIG_VALUE_0（http.extraHeader），不进命令行参数；
//   - GIT_CONFIG_NOSYSTEM=1、HOME 指到临时目录：不读系统里的和用户自己的 gitconfig；
//   - GIT_TERMINAL_PROMPT=0：没人守在终端前，不该停下来问口令；
//   - 进程环境里原有的 GIT_* / HOME / XDG_CONFIG_* 一律不带进去（一个 GIT_DIR 就够让 git 悄悄换一个仓库），
//     LC_ALL / LANG 也换成 C（报错原文明白固定，进 detail 的那一句不随部署机器的语言变）；其余的（PATH、
//     代理、证书……）照常继承。
func archiveGitEnvHeader(home, header string) []string {
	env := make([]string, 0, len(os.Environ())+7)
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		upper := strings.ToUpper(name)
		if strings.HasPrefix(upper, "GIT_") || strings.HasPrefix(upper, "XDG_CONFIG_") ||
			upper == "HOME" || upper == "LC_ALL" || upper == "LANG" {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1", "HOME="+home, "LC_ALL=C")
	if header != "" {
		return append(env, "GIT_CONFIG_COUNT=1",
			"GIT_CONFIG_KEY_0=http.extraHeader", "GIT_CONFIG_VALUE_0="+header)
	}
	return append(env, "GIT_CONFIG_COUNT=0")
}

// noGitRedirects：在 archiveGitEnvHeader 给的环境变量上再加一项 http.followRedirects=false（序号接在已有的一项
// http.extraHeader 之后；没有令牌时就是第 0 项）。git 取源码包的地址是 http 时用它（见 buildArchive）。
func noGitRedirects(env []string) []string {
	n := 0
	for _, kv := range env {
		if kv == "GIT_CONFIG_COUNT=1" {
			n = 1
		}
	}
	old, next := "GIT_CONFIG_COUNT="+strconv.Itoa(n), "GIT_CONFIG_COUNT="+strconv.Itoa(n+1)
	out := make([]string, 0, len(env)+2)
	for _, kv := range env {
		if kv == old {
			kv = next
		}
		out = append(out, kv)
	}
	index := strconv.Itoa(n)
	return append(out, "GIT_CONFIG_KEY_"+index+"=http.followRedirects", "GIT_CONFIG_VALUE_"+index+"=false")
}

// runGit：跑一条 git 命令（where 非空时先 -C 进去），给回标准输出（去首尾空白）。出了错分两类：
// ctx 到头了按 ctxArchiveErr；其余是 code + 固定的说明（gitFailedWhy），git 的报错原文只写进日志（见 gitErrText）。
func (f *AtomGitForge) runGit(ctx context.Context, gitPath string, env []string, where, code string, args ...string) (string, error) {
	full := args
	if where != "" {
		full = append([]string{"-C", where}, args...)
	}
	cmd := exec.CommandContext(ctx, gitPath, full...)
	cmd.Env = env
	cmd.WaitDelay = archiveKillGrace
	if f.archiveHook != nil {
		f.archiveHook(cmd)
	}
	var stdout, stderr limitedBuffer
	stdout.limit, stderr.limit = 1<<20, 64<<10
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return "", ctxArchiveErr(ctx)
		}
		return "", gitFailed(code, gitErrText(stderr.String(), stdout.String(), err, args[0]))
	}
	return strings.TrimSpace(stdout.String()), nil
}

// treeSize：一个提交上全部文件未压缩的总大小（git ls-tree -r -l：每个文件 / 符号链接的大小，按字节累加；
// 目录不占数，归档自己的头部也不算）。输出边读边累加，不整段读进内存。
func (f *AtomGitForge) treeSize(ctx context.Context, gitPath string, env []string, bare, sha string) (int64, error) {
	cmd := exec.CommandContext(ctx, gitPath, "-C", bare, "ls-tree", "-r", "-l", "--full-tree", "-z", sha)
	cmd.Env = env
	cmd.WaitDelay = archiveKillGrace
	if f.archiveHook != nil {
		f.archiveHook(cmd)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return 0, &OSError{err}
	}
	var stderr limitedBuffer
	stderr.limit = 64 << 10
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		if ctx.Err() != nil {
			return 0, ctxArchiveErr(ctx)
		}
		return 0, gitFailed("git_archive_failed", gitErrText("", "", err, "ls-tree"))
	}
	var total int64
	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	sc.Split(splitNUL)
	for sc.Scan() {
		total += treeEntrySize(sc.Text())
	}
	scanErr := sc.Err()
	if err := cmd.Wait(); err != nil || scanErr != nil {
		if ctx.Err() != nil {
			return 0, ctxArchiveErr(ctx)
		}
		if scanErr == nil {
			scanErr = err
		}
		return 0, gitFailed("git_archive_failed", gitErrText(stderr.String(), "", scanErr, "ls-tree"))
	}
	return total, nil
}

// treeEntrySize：git ls-tree -l 的一条（<mode> <类型> <提交号> <大小>\t<路径>）里的字节数。子模块那条没有大小，算 0。
func treeEntrySize(entry string) int64 {
	meta, _, _ := strings.Cut(entry, "\t")
	fields := strings.Fields(meta)
	if len(fields) < 4 || fields[1] == "commit" {
		return 0
	}
	n, err := strconv.ParseInt(fields[3], 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// splitNUL：按 \0 切开（git ls-tree -z 的条目以 \0 结尾——路径里有换行也不会切错）。
func splitNUL(data []byte, atEOF bool) (int, []byte, error) {
	if i := bytes.IndexByte(data, 0); i >= 0 {
		return i + 1, data[:i], nil
	}
	if atEOF && len(data) > 0 {
		return len(data), data, nil
	}
	return 0, nil, nil
}

// gitFailed：git 的一条命令失败了——回 502，detail 是「<错误码>: 」加固定的说明（gitFailedWhy），不带 git 的报错原文；
// 原文（logText）只写进服务端日志。
func gitFailed(code, logText string) error {
	return &archiveError{Status: http.StatusBadGateway, Code: code, Why: gitFailedWhy, Log: logText}
}

// gitFailedWhy：git 命令失败时回给调用方的固定说明。调用方要判断是哪一步出的错看错误码（git_fetch_failed 等）；
// 具体的原因（哪个地址连不上、哪个对象不存在）在服务端日志里。
const gitFailedWhy = "git 命令执行失败"

// gitErrText：git 的报错里写进服务端日志的那一句——标准错误的第一行；标准错误是空的就取标准输出的第一行；
// 都没有就把运行时的错误写上。控制字符去掉（终端转义、换行都算），最多 200 个字符。不把整段输出记下来。
// 它只进日志，不回给调用方（应答里的说明见 gitFailed）。
func gitErrText(stderr, stdout string, err error, what string) string {
	line := firstLine(stderr)
	if line == "" {
		line = firstLine(stdout)
	}
	if line == "" {
		line = "git " + what + " 失败"
		if err != nil {
			line += "（" + firstLine(err.Error()) + "）"
		}
	}
	return trunc(line, 200)
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return strings.TrimSpace(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, line))
}

// limitedBuffer：只留前 limit 个字节的缓冲，后面的丢掉——只是不让 git 的输出把内存吃光。
type limitedBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if remain := b.limit - b.buf.Len(); remain > 0 {
		if len(p) > remain {
			p = p[:remain]
		}
		b.buf.Write(p)
	}
	return len(p), nil
}

func (b *limitedBuffer) String() string { return b.buf.String() }

// ctxArchiveErr：取源码包这条路上 ctx 到头了。超过时限是 git_timeout；其余的（调用方走了）原样给 ctx.Err()。
func ctxArchiveErr(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return &archiveError{Status: http.StatusBadGateway, Code: "git_timeout",
			Why: "按提交取源码包超过 " + archiveTimeout.String() + "，已中断"}
	}
	return ctx.Err()
}

// ── 按提交号缓存（只用于 AtomGit 模式）────────────────────────

// archiveCache：AtomGit 模式按提交号缓存的源码包。键见 archiveCacheKey；文件 <键>.tar.gz 放在 dir 里，
// 总大小不超过 max。同一个键在进程内只取一次：后来的请求等那一次的结果（busy）。
// 缓存坏了（目录建不了、盘满……）只记日志，这一次照常供、只是不缓存——正事不耽误。
type archiveCache struct {
	dir  string
	max  int64
	log  *logx.Logger
	mu   sync.Mutex
	busy map[string]*archivePending
}

// archivePending：正在取（或者刚取完）的某一个键。done 关上之后 err / cached 才能读。
type archivePending struct {
	done   chan struct{}
	err    error // 那一次取回出的错
	cached bool  // 那一次取回来了、并且放进了缓存
}

// newArchiveCache：dir 是缓存目录，max 是总大小上限（字节）。调用方保证 dir 非空、max > 0。
func newArchiveCache(dir string, max int64, log *logx.Logger) *archiveCache {
	return &archiveCache{dir: dir, max: max, log: log}
}

// archiveCacheKey：仓库名 + 提交号 → 缓存文件名（十六进制的 sha256）。
func archiveCacheKey(repo, sha string) string {
	sum := sha256.Sum256([]byte(repo + "\x00" + sha))
	return hex.EncodeToString(sum[:])
}

// get：拿这个键的归档。命中（或者等到的那一次放进了缓存）→ 缓存文件上新开的句柄、hit；
// 否则调 fetch 取一次 → miss。fetch 的结果文件还没打开，交给调用方。
func (c *archiveCache) get(ctx context.Context, key string, fetch func(context.Context) (*archiveFile, error)) (*archiveFile, string, error) {
	final := filepath.Join(c.dir, key+".tar.gz")
	if file, err := openArchiveFile(final, ""); err == nil {
		return file, "hit", nil // 命中：不碰平台，也不占并发闸
	}
	c.mu.Lock()
	if p, busy := c.busy[key]; busy {
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, "", ctxArchiveErr(ctx)
		case <-p.done:
		}
		if p.cached {
			if file, err := openArchiveFile(final, ""); err == nil {
				return file, "hit", nil
			}
		}
		// 那一次没取回来（或者没能放进缓存）：等的人自己再取一次。那一次的错可能是它自己的请求出了状况
		// （比如调用方走了），不该算在别人头上
		file, err := fetch(ctx)
		return file, "miss", err
	}
	if file, err := openArchiveFile(final, ""); err == nil { // 排上队之前那一次刚好取完
		c.mu.Unlock()
		return file, "hit", nil
	}
	p := &archivePending{done: make(chan struct{})}
	if c.busy == nil {
		c.busy = map[string]*archivePending{}
	}
	c.busy[key] = p
	c.mu.Unlock()

	file, err := fetch(ctx)
	if err == nil {
		if cached := c.keep(file, key, final); cached != nil {
			file, p.cached = cached, true
		}
	}
	p.err = err
	close(p.done)
	c.mu.Lock()
	delete(c.busy, key)
	c.mu.Unlock()
	if err != nil {
		return nil, "", err
	}
	return file, "miss", nil
}

// keep：把取回来的归档放进缓存。先挪成 <键>.part 再改名：<键>.tar.gz——缓存目录里出现的都是完整的文件
// （读到一半的进程看到的不会是半截包）。放得进去就给回指向缓存文件的新句柄（原来的临时文件已经不在了，
// 它那边的临时目录顺手清掉）；放不进去给回 nil，这一次照常从临时文件供、只是不缓存。放进缓存之后清理一遍。
// 调用方交进来的文件还没打开：Windows 上打开着的文件挪不动（见 archiveFile.open）。
func (c *archiveCache) keep(file *archiveFile, key, final string) *archiveFile {
	part := filepath.Join(c.dir, key+".part")
	err := func() error {
		if err := os.MkdirAll(c.dir, 0o700); err != nil {
			return err
		}
		if err := moveFile(file.path, part); err != nil {
			return err
		}
		if err := os.Rename(part, final); err != nil {
			// 最后一步没成：挪回临时目录，这一次照常从临时文件供（挪不回去就删掉，别在缓存目录里留半截文件）
			if backErr := os.Rename(part, file.path); backErr != nil {
				_ = os.Remove(part)
			}
			return err
		}
		return nil
	}()
	if err != nil {
		c.warn(err)
		return nil
	}
	c.trim(filepath.Base(final))
	cached, err := openArchiveFile(final, "")
	if err != nil {
		c.warn(err)
		return nil
	}
	_ = file.Close() // 临时文件已经挪进缓存：这一下只是把临时目录清掉
	return cached
}

// trim：缓存目录的总大小超过上限时，按修改时间从旧到新删，直到不超过。刚放进去的那个（keep）只计入大小、
// 不会被删：它的修改时间就是现在，本来就排在最后，写在这里是为了不让并发放进来的另一个文件把它挤掉。
// 进程被杀时留下的 .part 放了 stalePartAge 还在就一并清掉。删不动的只记日志。
func (c *archiveCache) trim(keep string) {
	type entry struct {
		path  string
		size  int64
		mtime time.Time
	}
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return
	}
	var files []entry
	var total int64 // 目录里全部 .tar.gz 的总大小（含刚放进去的那个）
	cutoff := time.Now().Add(-stalePartAge)
	for _, e := range entries {
		info, err := e.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		name := e.Name()
		switch {
		case strings.HasSuffix(name, ".tar.gz"):
			total += info.Size()
			if name != keep {
				files = append(files, entry{path: filepath.Join(c.dir, name), size: info.Size(), mtime: info.ModTime()})
			}
		case strings.HasSuffix(name, ".part") && info.ModTime().Before(cutoff):
			c.remove(filepath.Join(c.dir, name))
		}
	}
	sort.Slice(files, func(i, j int) bool {
		if !files[i].mtime.Equal(files[j].mtime) {
			return files[i].mtime.Before(files[j].mtime)
		}
		return files[i].path < files[j].path // 同一秒放进来的：按名字，顺序也是定的
	})
	for _, e := range files {
		if total <= c.max {
			break
		}
		if err := os.Remove(e.path); err == nil {
			total -= e.size
		} else if c.log != nil {
			c.log.Warn("源码包缓存清理失败", "error", err.Error())
		}
	}
}

func (c *archiveCache) remove(path string) {
	if err := os.Remove(path); err != nil && c.log != nil {
		c.log.Warn("源码包缓存清理失败", "error", err.Error())
	}
}

func (c *archiveCache) warn(err error) {
	if c.log != nil {
		c.log.Warn("源码包缓存写入失败（这一次不缓存）", "error", err.Error())
	}
}

// moveFile：把 src 挪成 dst。不在同一个文件系统上改不了名（临时目录与缓存目录可能各在一块盘上），那就复制过去。
func moveFile(src, dst string) error {
	if err := os.Rename(src, dst); err == nil {
		return nil
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(dst)
		return err
	}
	return os.Remove(src)
}
