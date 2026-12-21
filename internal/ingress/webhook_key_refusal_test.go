package ingress

// 按密钥编号的地址上，被拒的请求对外不透露原因。
//
// 这条地址不带凭证就能打：回答里要是写着原因，谁都能拿一个编号来打听一个仓库现在的状态。
// 所以不论是哪种原因，对外都是同一句「unknown webhook key」；具体原因只进服务端日志。

import (
	"bytes"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

func TestWebhookKeyRoute_RefusalsDoNotRevealTheReason(t *testing.T) {
	h := newHarness(t, nil)
	fk := newFakeKeys()
	inState := func(state, secret, provider string) *WebhookKey {
		k := activeKey("", testRepo, secret)
		k.State, k.Provider = state, provider
		return k
	}
	cases := []struct {
		name   string
		key    *WebhookKey
		reason string // 日志里记的原因
	}{
		{"仓库停用", inState("suspended", testKeySecret, "atomgit"), "repository suspended"},
		{"租期到期", inState("expired", testKeySecret, "atomgit"), "repository expired"},
		{"仓库可用但没有密钥明文", inState("active", "", "atomgit"), "repository not active"},
		{"状态不认识", inState("weird", testKeySecret, "atomgit"), "repository not active"},
		{"密钥是给别的托管平台的", inState("active", testKeySecret, "github"), "unknown webhook key"},
		{"没有这把密钥", nil, "unknown webhook key"},
	}
	ids := make([]string, len(cases))
	for i, c := range cases {
		ids[i] = keyUUID(60 + i)
		if c.key != nil {
			c.key.KeyID = ids[i]
			fk.keys[ids[i]] = c.key
		}
	}

	var logs bytes.Buffer
	rt := &Runtime{cfg: h.cfg, red: logx.NewRedactor(), store: h.store, forge: h.forge, control: h.control,
		engine: h.engine, keys: newKeyCache(fk)}
	rt.log = logx.New(&logs, logx.Info, rt.red)
	rt.handler = rt.buildHandler()

	var answers []string
	at := freezeClock(t, time.Unix(1796287724, 0).UTC())
	for i, c := range cases {
		*at = at.Add(time.Second) // 每次隔一秒：这里的每一次都要真的问到控制面（同一个来源地址每秒能查的次数有限）
		body := &countingBody{}
		payload := pushBody(t, testRepo)
		rec := postKeyed(t, rt, "/webhook/atomgit/"+ids[i], keyRequest{body: payload, read: body, event: "Push Hook",
			headers: map[string]string{SignatureHeader: Signature(testKeySecret, payload)}})
		wantRefused(t, rec, http.StatusForbidden, "unknown webhook key")
		if body.reads != 0 {
			t.Errorf("%s：请求体被读了 %d 次（该拒在验签之前，不该碰请求体）", c.name, body.reads)
		}
		answers = append(answers, rec.Body.String())
		if out := logs.String(); !strings.Contains(out, `"reason":"`+c.reason+`"`) {
			t.Errorf("%s：日志里没有原因 %q", c.name, c.reason)
		}
	}
	// 六种原因在应答上分不出来：一字不差
	for i, answer := range answers {
		wantEqual(t, cases[i].name+" 的应答", answer, answers[0])
	}
	// 日志里带着被拒的是哪个编号
	if out := logs.String(); !strings.Contains(out, `"key_id":"`+ids[0]+`"`) {
		t.Errorf("日志里没有记被拒的编号：%s", trunc(out, 400))
	}
}
