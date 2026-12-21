package ingress

// 控制面客户端：接入层用到四件事——建 run（POST /v1/runs）、查 run、取消 run、按编号取 webhook 密钥。
//
// 鉴权 = 控制面的服务令牌（Authorization: Bearer）。响应信封 {ok, data, error}；
// 建 run 重投时响应头带 X-Ohpcd-Idempotent-Replay: 1（与 `ohpcd-scheduler smoke simulate` 同一约定）。

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// ReplayHeader：控制面在重投回放时带的响应头（值 "1"）。
const ReplayHeader = "X-Ohpcd-Idempotent-Replay"

// ControlAPI：引擎用到的三件事（测试里换成假控制面）。
// run 的形状是控制面 GET /v1/runs/{id} 的返回：不是对象就原样给（可能是 nil 或别的类型，由引擎判）。
type ControlAPI interface {
	// CreateRun → (是否新建, 备注, run, 是否重投回放)。备注：duplicate（重投）/ 不触发的原因 / 需要放行的原因。
	CreateRun(ctx context.Context, provider, repo string, event map[string]any, workflowPath, workflowContent, tenantID string) (created bool, reason any, run any, replay bool, err error)
	GetRun(ctx context.Context, runID string) (map[string]any, error)
	CancelRun(ctx context.Context, runID, reason string) (map[string]any, error)
	Close() error
}

type ControlClient struct {
	base   string
	client *http.Client
	token  string
}

func NewControlClient(baseURL, token string, timeout time.Duration) *ControlClient {
	return &ControlClient{
		base:   strings.TrimRight(baseURL, "/"),
		client: noRedirectClient(timeout),
		token:  token,
	}
}

func (c *ControlClient) Close() error {
	c.client.CloseIdleConnections()
	return nil
}

// marshalBody：请求体的编码规矩——json.dumps(ensure_ascii=False, separators=(",", ":")) 再
// encode("utf-8")：非 ASCII 原样（不把 < > & 转成 \u003c），紧凑；键序按 od / 结构体，普通 map 按字母序。
// 文本里带孤立代理字符时是 UnicodeEncodeError（编码错误，不是 HTTP 错误）。
func marshalBody(v any) ([]byte, error) {
	text, err := pyDumps(v)
	if err != nil {
		return nil, err
	}
	if err := encodeUTF8(text); err != nil {
		return nil, err
	}
	return []byte(text), nil
}

// call：发请求、拆信封。→ (data, 是否重投回放)。
// 连不上 / 超时 / 响应不是 JSON / 信封里 ok 不为真 / 缺 data → ControlError（交给引擎按退避重试）。
// 请求体编码失败（UnicodeEncodeError）原样往上抛：它不是 HTTP 错误，不进退避。
func (c *ControlClient) call(ctx context.Context, method, path string, payload map[string]any) (map[string]any, bool, error) {
	status, data, replay, err := c.do(ctx, method, path, payload)
	if err != nil {
		return nil, false, err
	}
	dict, isDict := data.(map[string]any)
	if !isDict {
		return nil, false, &ControlError{status, "响应缺 data: " + path}
	}
	return dict, replay, nil
}

// LookupWebhookKey：按密钥编号向控制面取验签密钥（GET /v1/webhook-keys/{编号}，服务令牌）。
// → (密钥, nil)；控制面答 data 为 null = 没有这把密钥（或已吊销）→ (nil, nil)。
func (c *ControlClient) LookupWebhookKey(ctx context.Context, keyID string) (*WebhookKey, error) {
	path := "/v1/webhook-keys/" + url.PathEscape(keyID)
	status, data, _, err := c.do(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, nil
	}
	dict, isDict := data.(map[string]any)
	if !isDict {
		return nil, &ControlError{status, "响应缺 data: " + path}
	}
	return webhookKeyOf(dict), nil
}

// do：call 的前半段——发请求、拆信封，把 HTTP 状态码和 data 原样交给调用方判（data 可能是 null 或别的类型）。
func (c *ControlClient) do(ctx context.Context, method, path string, payload map[string]any) (int, any, bool, error) {
	var rdr io.Reader
	if payload != nil {
		b, err := marshalBody(payload)
		if err != nil {
			var ie *internalError
			if errors.As(err, &ie) {
				return 0, nil, false, err
			}
			return 0, nil, false, &ControlError{0, errKind(err) + ": " + path}
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rdr)
	if err != nil {
		return 0, nil, false, &ControlError{0, errKind(err) + ": " + path}
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.client.Do(req)
	if err != nil {
		// 连不上 / 超时：交给引擎按退避重试
		return 0, nil, false, &ControlError{0, errKind(err) + ": " + path}
	}
	defer drain(resp)
	raw, err := io.ReadAll(io.LimitReader(resp.Body, forgeBodyRead))
	if err != nil {
		return 0, nil, false, &ControlError{0, "ReadError: " + path}
	}
	body, err := decodeJSON(raw)
	if err != nil {
		return 0, nil, false, &ControlError{0, "响应不是 JSON: " + path}
	}
	envelope, isDict := body.(map[string]any)
	if resp.StatusCode >= 400 || !isDict || !truthy(envelope["ok"]) {
		var what any = body
		if isDict {
			what = envelope["error"]
		}
		return resp.StatusCode, nil, false, &ControlError{resp.StatusCode, what}
	}
	return resp.StatusCode, envelope["data"], resp.Header.Get(ReplayHeader) == "1", nil
}

// CreateRun → (是否新建, 备注, run, 是否重投回放)。
// 控制面按 (provider, full_name) 登记：provider 是托管平台，full_name 是完整 owner/repo。
func (c *ControlClient) CreateRun(ctx context.Context, provider, repo string, event map[string]any, workflowPath, workflowContent, tenantID string) (bool, any, any, bool, error) {
	payload := map[string]any{
		"repo":     map[string]any{"provider": provider, "full_name": repo},
		"event":    event,
		"workflow": map[string]any{"path": workflowPath, "content": workflowContent},
	}
	if tenantID != "" {
		payload["tenant_id"] = tenantID
	}
	data, replay, err := c.call(ctx, http.MethodPost, "/v1/runs", payload)
	if err != nil {
		return false, nil, nil, false, err
	}
	created, ok := data["created"]
	if !ok {
		return false, nil, nil, false, &KeyError{"created"}
	}
	reason, ok := data["reason"]
	if !ok {
		return false, nil, nil, false, &KeyError{"reason"}
	}
	run, ok := data["run"]
	if !ok {
		return false, nil, nil, false, &KeyError{"run"}
	}
	return truthy(created), reason, run, replay, nil
}

func (c *ControlClient) GetRun(ctx context.Context, runID string) (map[string]any, error) {
	data, _, err := c.call(ctx, http.MethodGet, "/v1/runs/"+url.PathEscape(runID), nil)
	return data, err
}

func (c *ControlClient) CancelRun(ctx context.Context, runID, reason string) (map[string]any, error) {
	data, _, err := c.call(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(runID)+"/cancel", map[string]any{"reason": reason})
	return data, err
}
