// 工位按任务取源码包。
//
//	GET /v1/runners/tasks/{task_id}/source/archive[?ref=…][&sha=…]
//
// Runner 内置的 actions/checkout 向控制面要源码包：控制面先确认这条任务确实在这个工位手上、要取的提交就是
// 这次构建的提交（job.source，见 runs.JobSource），再回调接入层去取（dispatch.Client.OpenArchive），边读边
// 转发——线上字节原样，大仓库也不占内存。每取一次记一条审计 task.source_fetched，取不到也记（带错误码）。
//
// 成功的应答不走信封：响应体就是源码包（application/gzip 的 tar.gz，仓库根在顶层、不带 .git）。

package ciapi

import (
	"context"
	"io"
	"math/big"
	"net/http"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/credential"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// archiveMediaType：接入层没说 Content-Type 时按这个。
const archiveMediaType = "application/gzip"

// archiveChunk：转发时一次读多少字节。
const archiveChunk = 32 * 1024

// archiveHeaders：接入层给了就转带给工位的四个应答头（左边是接入层那边的名字）。
var archiveHeaders = [][2]string{
	{"content-length", "Content-Length"},
	{"content-disposition", "Content-Disposition"},
	{"x-ohpcd-archive-sha", "X-Ohpcd-Archive-Sha"},
	{"x-ohpcd-archive-cache", "X-Ohpcd-Archive-Cache"},
}

// asUUID：任务号规范成 UUID 的写法；不是 UUID → 422 validation_error。
func asUUID(taskID string) (control.UUID, error) {
	parsed, err := control.ParseUUID(taskID)
	if err != nil {
		return control.UUID{}, domain.Validation("task_id 必须是 UUID")
	}
	return parsed, nil
}

// sourceText：source 里这个键的文本；没有或是假值时是空串。
func sourceText(source *py.OD, key string) string {
	v, _ := source.Get(key)
	if py.Truthy(v) {
		return py.Str(v)
	}
	return ""
}

// pullNumber：这条任务由合并请求事件触发 → 合并请求编号；不是（或编号不是正整数）→ nil。
//
// 接入层按编号向托管平台确认头提交在哪个仓库（可能是 fork）。fork 仓库名不从事件载荷里拿：
// 持有仓库机密的人可以伪造载荷，而取源码会带着平台令牌去那个仓库。
func pullNumber(payload *py.OD) *big.Int {
	job, _ := payload.Get("job")
	jobDict, _ := job.(*py.OD)
	if jobDict == nil {
		return nil
	}
	context, _ := jobDict.Get("context")
	ctx, _ := context.(*py.OD)
	if ctx == nil {
		return nil
	}
	github, _ := ctx.Get("github")
	gh, _ := github.(*py.OD)
	if gh == nil {
		return nil
	}
	if name, _ := gh.Get("event_name"); name != "pull_request" {
		return nil
	}
	event, _ := gh.Get("event")
	ev, _ := event.(*py.OD)
	if ev == nil {
		return nil
	}
	pull, _ := ev.Get("pull_request")
	pr, _ := pull.(*py.OD)
	if pr == nil {
		return nil
	}
	number, _ := pr.Get("number")
	if _, isBool := number.(bool); isBool {
		return nil
	}
	parsed, err := py.IntBigFromString(py.Str(number))
	if err != nil {
		// int(str(number)) 的 ValueError
		return nil
	}
	if parsed.Sign() <= 0 {
		return nil
	}
	return parsed
}

// sourceSession：取源码包那条接口的会话（测试可以换）。
func (h *handlers) sourceSession(ctx context.Context, fn func(pgx.Tx) error) error {
	if h.sourceTx != nil {
		return h.sourceTx(ctx, fn)
	}
	return h.Tx(ctx, fn)
}

// heldPayload：这个工位此刻是否持有这条任务（测试可以换）。
func (h *handlers) heldPayload(ctx context.Context, tx pgx.Tx, f lease.Fenced) (*py.OD, error) {
	if h.sourceHeld != nil {
		return h.sourceHeld(ctx, tx, f)
	}
	return lease.HeldPayload(ctx, tx, f)
}

// openArchive：向接入层取源码包（dispatch.Client.OpenArchive；测试可以换）。
func (h *handlers) openArchive(ctx context.Context, in dispatch.ArchiveCall) (*dispatch.ArchiveStream, error) {
	if h.sourceOpen != nil {
		return h.sourceOpen(ctx, in)
	}
	return h.Dispatch.OpenArchive(ctx, in)
}

// recordSourceFetch：记一条 task.source_fetched。error 为空串即不带 error 键。
// 每次取（成功或失败）各记一条，自己开一个会话。
func (h *handlers) recordSourceFetch(ctx context.Context, taskID string, identity *credential.WorkerIdentity,
	source *py.OD, ok bool, errorCode string) error {
	kv := []any{
		"repository", sourceText(source, "repository"),
		"ref", sourceText(source, "ref"),
		"sha", sourceText(source, "sha"),
		"ok", ok,
	}
	// 任务描述里写了平台的才记：这次是按哪个平台去取的（任务描述里没有平台的不带这一项）
	if provider := sourceText(source, "provider"); provider != "" {
		kv = append(kv, "provider", provider)
	}
	if errorCode != "" {
		kv = append(kv, "error", errorCode)
	}
	return h.sourceSession(ctx, func(tx pgx.Tx) error {
		return h.recordTask(ctx, tx, taskID, audit.Entry{
			Type:    cifeature.TaskSourceFetched,
			Actor:   "worker:" + identity.WorkerID,
			Payload: py.NewOD(kv...),
		})
	})
}

// recordTask：audit.RecordTask（测试可以换）。
func (h *handlers) recordTask(ctx context.Context, tx pgx.Tx, taskID string, e audit.Entry) error {
	if h.sourceAudit != nil {
		_, err := h.sourceAudit(ctx, tx, taskID, e)
		return err
	}
	_, err := audit.RecordTask(ctx, tx, taskID, e)
	return err
}

// sourceArchive：工位按任务取源码包。
//
// 步骤：
//  1. task_id 不是 UUID → 422（先于查库）；
//  2. 任务不在这个工位手上（不是它认领的、租约被回收过、已经离开它）→ 409 fencing_conflict；
//  3. 这条任务没有可取的源码（不是 ci.actions 任务、载荷里没有 job.source 或它说不可用）→ 404 source_unavailable；
//  4. 工位要的 ref / sha 与这次构建的提交对不上 → 422 source_mismatch——只能取这次构建的提交；
//  5. 向接入层取：取不到（接入层的四类业务错误）记一条带错误码的审计后原样报错；取到记一条成功的审计，
//     然后把应答体原样转发给工位。
func (h *handlers) sourceArchive(ctx context.Context, req *api.Request) (any, error) {
	identity := api.WorkerOf(req)
	if req.Auth.Fencing == nil {
		panic(api.ErrWiring("身份依赖（fencing token）"))
	}
	taskID, err := asUUID(req.Path["task_id"])
	if err != nil {
		return nil, err
	}
	held, err := api.FencingOf(req)
	if err != nil {
		return nil, err
	}
	// 查库与审计用的都是规范写法的任务号（asUUID 的返回值）
	held.TaskID = taskID.String()
	var payload *py.OD
	if err = h.sourceSession(ctx, func(tx pgx.Tx) error {
		var err error
		payload, err = h.heldPayload(ctx, tx, held)
		return err
	}); err != nil {
		return nil, err
	}
	if payload == nil {
		return nil, lease.FencingConflict("任务不在这个工位手上（租约已被回收，或任务已经离开这个工位）")
	}
	job, _ := payload.Get("job")
	jobDict, _ := job.(*py.OD)
	var source *py.OD
	if jobDict != nil {
		s, _ := jobDict.Get("source")
		source, _ = s.(*py.OD)
	}
	kind, _ := payload.Get("type")
	// source.get("available")：没有 source（不是字典）时当作不可用
	var available any
	if source != nil {
		available, _ = source.Get("available")
	}
	if source == nil || kind != runs.TaskType || !py.Truthy(available) {
		return nil, domain.NotFound("这条任务没有可取的源码").WithCode("source_unavailable")
	}
	wantRef := sourceText(source, "ref")
	wantSHA := sourceText(source, "sha")
	ref := api.TextPtr(req.Query["ref"])
	sha := api.TextPtr(req.Query["sha"])
	// 工位报的 ref 可以是全名、短名，也可以直接报提交号；不给就是取这次构建的那个
	namesTheSameRef := ref == nil || *ref == "" || *ref == wantRef || py.Lower(*ref) == py.Lower(wantSHA) ||
		(*ref != "" && strings.HasSuffix(wantRef, "/"+*ref))
	if !namesTheSameRef || (sha != nil && py.Lower(*sha) != py.Lower(wantSHA)) {
		clip := wantSHA
		ellipsis := ""
		if runes := py.Runes(wantSHA); len(runes) > 12 {
			clip, ellipsis = string(runes[:12]), "…"
		}
		return nil, domain.Validation("要取的源码与这条任务对不上：只能取这次构建的提交（"+clip+ellipsis+"）").
			WithCode("source_mismatch").WithDetailsOD("sha", wantSHA)
	}
	// 任务描述里写了平台的（job.source.provider）也一起带上：接入层照它去取，不必按提交号反查
	upstream, err := h.openArchive(ctx, dispatch.ArchiveCall{
		Repo: sourceText(source, "repository"), Ref: wantRef, SHA: wantSHA, PR: pullNumber(payload),
		Provider: sourceText(source, "provider"),
	})
	if err != nil {
		if de, ok := domain.AsError(err); ok {
			// 取不到也记一条（带错误码），再把接入层那边的错误原样交回去
			if recErr := h.recordSourceFetch(ctx, held.TaskID, identity, source, false, de.Code); recErr != nil {
				return nil, recErr
			}
		}
		return nil, err
	}
	if err = h.recordSourceFetch(ctx, held.TaskID, identity, source, true, ""); err != nil {
		_ = upstream.Close()
		return nil, err
	}
	// 不让任何一层缓存源码包；包来自仓库代码，也不让浏览器嗅探成别的类型
	headers := [][2]string{{"Cache-Control", "no-store"}, {"X-Content-Type-Options", "nosniff"}}
	for _, pair := range archiveHeaders {
		if value := upstream.Header.Get(pair[0]); value != "" {
			headers = append(headers, [2]string{pair[1], value})
		}
	}
	mediaType := upstream.Header.Get("Content-Type")
	if mediaType == "" {
		mediaType = archiveMediaType
	}
	// 边读边发：读完（或对端断开）才关掉上游应答，连接归还
	return api.NewRawResponse(mediaType, headers, false, func(w io.Writer) error {
		defer upstream.Close()
		return forwardArchive(w, upstream)
	}), nil
}

// forwardArchive：线上字节原样转发（不解码、不另缓冲）：每读到一块就发出去——大仓库不占内存，工位那边
// 也不用等整个包到齐。
func forwardArchive(w io.Writer, r io.Reader) error {
	flusher, _ := w.(http.Flusher)
	buf := make([]byte, archiveChunk)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return werr
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}
