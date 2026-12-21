package ingress

// 外来的投递按「仓库 + 投递编号」查重。
//
// 账本的主键只有编号一列，所有仓库的投递共用；各个仓库的发送方各发各的编号，撞号是常事。要钉住的事：
//   - 仓库 A 先用了一个编号，仓库 B 用同一个编号发来的真实投递照样收下——两条投递地址都一样，发送方没带编号
//     （按内容指纹生成编号）时也一样；
//   - 同一个仓库把同一个编号再发一次才是重发；应答里的 delivery_id 一直是调用方给的那个；
//   - 编号被「还没处理到」或「处理时被忽略」的行占着时，从那一行留下的载荷里认仓库；
//   - 有人抢先发一个长得像「带仓库的编号」的编号，也占不住别人的；
//   - 改动之前落下的行（编号不带仓库）照常生效，带着它们重新打开账本不出错；
//   - 对账补建、定时触发的投递还用它们自己的编号，保留前缀的拒绝规则不变。

import (
	"net/http"
	"path/filepath"
	"strings"
	"testing"
)

// otherRepo：第二个仓库。名字是编的，只用来和夹具仓库区分。
const otherRepo = "ohpcd-demo/other"

// secondRepoFixture：本地目录模式下也给第二个仓库放一份同样的工作流夹具——它的投递也要能走完建 run 那一步。
func secondRepoFixture(t *testing.T, h *harness) {
	t.Helper()
	copyTree(t, filepath.Join(testdataDir, "repos", filepath.FromSlash(testRepo)),
		filepath.Join(h.cfg.LocalRoot, filepath.FromSlash(otherRepo)))
}

// postKeyedAs：按密钥编号的地址上，用 keyID 那把密钥发一条 push（事件头 Push Hook，投递编号是 delivery）。
// 返回应答的正文。
func postKeyedAs(t *testing.T, rt *Runtime, keyID, event, delivery string, body []byte) string {
	t.Helper()
	rec := postKeyed(t, rt, "/webhook/atomgit/"+keyID, keyRequest{body: body, event: event, headers: map[string]string{
		SignatureHeader: Signature(testKeySecret, body), "X-GitCode-Delivery": delivery}})
	wantEqual(t, "按密钥编号的地址的应答码", rec.Code, http.StatusOK)
	return rec.Body.String()
}

// postInstance：实例级密钥的 AtomGit 地址上发一条投递（按实例级密钥签名）。返回应答的正文。
func postInstance(t *testing.T, rt *Runtime, event, delivery string, body []byte) string {
	t.Helper()
	rec := postKeyed(t, rt, "/webhook/atomgit", keyRequest{body: body, event: event, headers: map[string]string{
		SignatureHeader: Signature(testSecret, body), "X-GitCode-Delivery": delivery}})
	wantEqual(t, "实例级地址的应答码", rec.Code, http.StatusOK)
	return rec.Body.String()
}

func TestWebhookKeyRoute_DeliveryIDIsOnlyAReplayWithinTheSameRepo(t *testing.T) {
	rt, h, fk := newKeyServer(t)
	secondRepoFixture(t, h)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	otherKey := keyUUID(21)
	fk.keys[otherKey] = activeKey(otherKey, otherRepo, testKeySecret)

	wantEqual(t, "仓库 A 的第一次", postKeyedAs(t, rt, testKeyID, "Push Hook", "shared-1", pushBody(t, testRepo)),
		`{"status":"accepted","delivery_id":"shared-1"}`)
	// 仓库 B 用同一个编号发来它自己的投递：不是重发
	wantEqual(t, "仓库 B 的第一次", postKeyedAs(t, rt, otherKey, "Push Hook", "shared-1", pushBody(t, otherRepo)),
		`{"status":"accepted","delivery_id":"shared-1"}`)
	wantEqual(t, "仓库 A 重发", postKeyedAs(t, rt, testKeyID, "Push Hook", "shared-1", pushBody(t, testRepo)),
		`{"status":"replay","delivery_id":"shared-1"}`)
	wantEqual(t, "仓库 B 重发", postKeyedAs(t, rt, otherKey, "Push Hook", "shared-1", pushBody(t, otherRepo)),
		`{"status":"replay","delivery_id":"shared-1"}`)

	// 账本里是两条投递：先到的仍按调用方给的编号，后到的换了一个带仓库的编号
	wantEqual(t, "仓库 A 那一行的载荷", mustDelivery(t, h, "shared-1").Payload, string(pushBody(t, testRepo)))
	scoped := scopedDeliveryID(SourceAtomGit, otherRepo, "shared-1")
	wantEqual(t, "带仓库的编号的写法", scoped, "atomgit/ohpcd-demo/other:shared-1")
	wantEqual(t, "仓库 B 那一行的载荷", mustDelivery(t, h, scoped).Payload, string(pushBody(t, otherRepo)))
	rows, err := h.store.ListDeliveries(50)
	wantNoError(t, "读账本", err)
	wantEqual(t, "账本里的投递数", len(rows), 2)

	// 两条都照常建 run，各报各的仓库；报给控制面的 delivery_id 是账本里实际用的编号
	tick(t, h)
	wantState(t, h, "shared-1", "submitted")
	wantState(t, h, scoped, "submitted")
	reported := map[string]string{}
	for _, call := range h.control.created {
		reported[pyStr(call["repo"])] = pyStr(eventOf(t, call)["delivery_id"])
	}
	wantEqual(t, "报给控制面的投递编号（按仓库）", reported, map[string]string{testRepo: "shared-1", otherRepo: scoped})
}

func TestWebhookInstanceRoute_DeliveryIDIsOnlyAReplayWithinTheSameRepo(t *testing.T) {
	rt, h, _ := newKeyServer(t)
	secondRepoFixture(t, h)

	wantEqual(t, "仓库 A 的第一次", postInstance(t, rt, "Push Hook", "same-7", pushBody(t, testRepo)),
		`{"status":"accepted","delivery_id":"same-7"}`)
	// 实例级密钥是所有仓库共用的：仓库是从载荷里认出来的，B 用同一个编号发来的投递不是重发
	wantEqual(t, "仓库 B 用同一个编号", postInstance(t, rt, "Push Hook", "same-7", pushBody(t, otherRepo)),
		`{"status":"accepted","delivery_id":"same-7"}`)
	wantEqual(t, "仓库 B 重发", postInstance(t, rt, "Push Hook", "same-7", pushBody(t, otherRepo)),
		`{"status":"replay","delivery_id":"same-7"}`)
	wantEqual(t, "仓库 A 重发", postInstance(t, rt, "Push Hook", "same-7", pushBody(t, testRepo)),
		`{"status":"replay","delivery_id":"same-7"}`)

	// 另一个平台上的仓库也用这个编号：平台上都带着，互不相干
	bodyGitHub := githubPushBody(t, otherRepo, pushHead)
	wantEqual(t, "GitHub 上仓库 B 的第一次", postGitHub(t, rt, "/webhook/github", "push", "same-7", bodyGitHub).Body.String(),
		`{"status":"accepted","delivery_id":"same-7"}`)
	wantEqual(t, "GitHub 上仓库 B 重发", postGitHub(t, rt, "/webhook/github", "push", "same-7", bodyGitHub).Body.String(),
		`{"status":"replay","delivery_id":"same-7"}`)

	tick(t, h)
	wantEqual(t, "AtomGit 上仓库 A 那一行", wantState(t, h, "same-7", "submitted").Repo, testRepo)
	wantEqual(t, "AtomGit 上仓库 B 那一行",
		wantState(t, h, scopedDeliveryID(SourceAtomGit, otherRepo, "same-7"), "submitted").Repo, otherRepo)
	wantEqual(t, "GitHub 上仓库 B 那一行",
		wantState(t, h, scopedDeliveryID(SourceGitHub, otherRepo, "same-7"), "submitted").Repo, otherRepo)
}

func TestWebhook_DeliveryIDWithoutAHeaderIsScopedToTheRepoToo(t *testing.T) {
	rt, h, _ := newKeyServer(t)
	body := pushBody(t, testRepo)
	// 发送方没带投递编号时按内容指纹生成编号。别的仓库先占了同一个编号（账本里以别的途径落的行，这里直接落一行来模拟）
	fingerprint := "sha1-" + contentFingerprint(body)
	insertDelivery(t, h.store, fingerprint, func(d *DeliveryInsert) { d.Repo = otherRepo })

	rec := postKeyed(t, rt, "/webhook/atomgit", keyRequest{body: body, event: "Push Hook",
		headers: map[string]string{SignatureHeader: Signature(testSecret, body)}})
	wantEqual(t, "没带编号的第一次", rec.Body.String(), `{"status":"accepted","delivery_id":"`+fingerprint+`"}`)
	wantEqual(t, "落下的那一行", mustDelivery(t, h, scopedDeliveryID(SourceAtomGit, testRepo, fingerprint)).Payload, string(body))
	rec = postKeyed(t, rt, "/webhook/atomgit", keyRequest{body: body, event: "Push Hook",
		headers: map[string]string{SignatureHeader: Signature(testSecret, body)}})
	wantEqual(t, "同一份内容再发一遍", rec.Body.String(), `{"status":"replay","delivery_id":"`+fingerprint+`"}`)

	// 先占着这个编号的那一行原样不动
	wantEqual(t, "先前那一行的仓库", mustDelivery(t, h, fingerprint).Repo, otherRepo)
}

func TestWebhook_AnUnprocessedOrIgnoredRowOfAnotherRepoDoesNotMakeAReplay(t *testing.T) {
	rt, h, fk := newKeyServer(t)
	secondRepoFixture(t, h)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	otherKey := keyUUID(22)
	fk.keys[otherKey] = activeKey(otherKey, otherRepo, testKeySecret)

	// 仓库 A 先发一条处理时会被忽略的载荷（不是 push 也不是合并请求事件），后台还没处理到它——账本里那一行的仓库列
	// 还是空的
	ignored := jsonBytes(t, map[string]any{"project": map[string]any{"path_with_namespace": testRepo}, "zen": "fake"})
	wantEqual(t, "仓库 A 会被忽略的那条", postKeyedAs(t, rt, testKeyID, "Ping Hook", "hold-1", ignored),
		`{"status":"accepted","delivery_id":"hold-1"}`)
	// 仓库 B 用同一个编号发来一条真实的 push：得收下
	wantEqual(t, "仓库 B 的真实投递", postKeyedAs(t, rt, otherKey, "Push Hook", "hold-1", pushBody(t, otherRepo)),
		`{"status":"accepted","delivery_id":"hold-1"}`)
	wantEqual(t, "仓库 B 重发", postKeyedAs(t, rt, otherKey, "Push Hook", "hold-1", pushBody(t, otherRepo)),
		`{"status":"replay","delivery_id":"hold-1"}`)
	wantEqual(t, "仓库 A 重发", postKeyedAs(t, rt, testKeyID, "Ping Hook", "hold-1", ignored),
		`{"status":"replay","delivery_id":"hold-1"}`)

	// 载荷里认不出仓库的行只可能出现在实例级地址上（按密钥编号的地址要求载荷里的仓库就是密钥所属的仓库）：别的仓库用
	// 同一个编号发来的真实投递照样收下（两边内容不同）；那份内容原样再发一遍才是重发
	unknown := jsonBytes(t, map[string]any{"zen": "fake"})
	wantEqual(t, "认不出仓库的那条", postInstance(t, rt, "Ping Hook", "hold-2", unknown),
		`{"status":"accepted","delivery_id":"hold-2"}`)
	wantEqual(t, "仓库 B 用同一个编号", postKeyedAs(t, rt, otherKey, "Push Hook", "hold-2", pushBody(t, otherRepo)),
		`{"status":"accepted","delivery_id":"hold-2"}`)
	wantEqual(t, "认不出仓库的那条重发", postInstance(t, rt, "Ping Hook", "hold-2", unknown),
		`{"status":"replay","delivery_id":"hold-2"}`)

	rows, err := h.store.ListDeliveries(50)
	wantNoError(t, "读账本", err)
	wantEqual(t, "账本里的投递数", len(rows), 4)
}

func TestWebhook_LookAlikeScopedIDsCannotBeSquatted(t *testing.T) {
	rt, h, fk := newKeyServer(t)
	secondRepoFixture(t, h)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	otherKey := keyUUID(23)
	fk.keys[otherKey] = activeKey(otherKey, otherRepo, testKeySecret)

	// 调用方给的编号里本来就能带斜杠和冒号：仓库 A 抢先把「仓库 B 的带仓库的编号」当普通编号发进来
	scoped := scopedDeliveryID(SourceAtomGit, otherRepo, "squat-1")
	for _, id := range []string{"squat-1", scoped, scoped + "-2"} {
		wantEqual(t, "仓库 A 抢占 "+id, postKeyedAs(t, rt, testKeyID, "Push Hook", id, pushBody(t, testRepo)),
			`{"status":"accepted","delivery_id":"`+id+`"}`)
	}
	// 仓库 B 用 squat-1 发来的投递仍然收下：带仓库的编号被占了就往后加序号
	wantEqual(t, "仓库 B 的第一次", postKeyedAs(t, rt, otherKey, "Push Hook", "squat-1", pushBody(t, otherRepo)),
		`{"status":"accepted","delivery_id":"squat-1"}`)
	wantEqual(t, "仓库 B 的那一行落在", mustDelivery(t, h, scoped+"-3").Payload, string(pushBody(t, otherRepo)))
	wantEqual(t, "仓库 B 重发", postKeyedAs(t, rt, otherKey, "Push Hook", "squat-1", pushBody(t, otherRepo)),
		`{"status":"replay","delivery_id":"squat-1"}`)
}

func TestWebhookDeliveryLedger_RowsFromBeforeRepoScopedDedupStillWork(t *testing.T) {
	rt, h, fk := newKeyServer(t)
	secondRepoFixture(t, h)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	otherKey := keyUUID(24)
	fk.keys[otherKey] = activeKey(otherKey, otherRepo, testKeySecret)
	body := pushBody(t, testRepo)

	// 改动之前落下的三行：编号就是调用方给的那个。仓库列要等处理过才有值；被忽略过的行带着仓库
	insertDelivery(t, h.store, "old-1", func(d *DeliveryInsert) { d.EventHeader = "Push Hook"; d.Payload = string(body) })
	insertDelivery(t, h.store, "old-2", func(d *DeliveryInsert) {
		d.EventHeader = "Push Hook"
		d.Repo = testRepo
		d.Payload = string(body)
	})
	insertDelivery(t, h.store, "old-3", func(d *DeliveryInsert) {
		d.EventHeader = "Push Hook"
		d.Repo = otherRepo
		d.Payload = string(pushBody(t, otherRepo))
	})

	// 带着这些行重新打开账本（升级之后启动）：不出错，行都在
	reopened, err := OpenStore(h.cfg.DBPath, h.cfg.RepoProvider)
	wantNoError(t, "重新打开账本", err)
	t.Cleanup(func() { _ = reopened.Close() })
	for _, id := range []string{"old-1", "old-2", "old-3"} {
		row, err := reopened.GetDelivery(id)
		wantNoError(t, "取 "+id, err)
		wantBool(t, id+" 还在", row != nil, true)
	}

	// 同一个仓库把旧编号再发一遍：是重发（旧行照常生效）
	wantEqual(t, "没处理过的旧行", postKeyedAs(t, rt, testKeyID, "Push Hook", "old-1", body),
		`{"status":"replay","delivery_id":"old-1"}`)
	wantEqual(t, "处理过的旧行", postKeyedAs(t, rt, testKeyID, "Push Hook", "old-2", body),
		`{"status":"replay","delivery_id":"old-2"}`)
	// 别的仓库用旧编号发来它自己的投递：收下，旧行原样不动
	wantEqual(t, "别的仓库用旧编号", postKeyedAs(t, rt, otherKey, "Push Hook", "old-1", pushBody(t, otherRepo)),
		`{"status":"accepted","delivery_id":"old-1"}`)
	wantEqual(t, "旧行的载荷没被覆盖", mustDelivery(t, h, "old-1").Payload, string(body))

	// 旧编号上的重放、重新运行照常
	tick(t, h)
	wantState(t, h, "old-1", "submitted")
	done, err := h.engine.Replay("old-1")
	wantNoError(t, "重新排队", err)
	wantBool(t, "按旧编号重新排队", done, true)
	out, err := h.engine.Rerun(testCtx, "old-2", rerunOptions{})
	wantNoError(t, "按旧编号重新运行", err)
	wantEqual(t, "重新运行的投递编号", out.DeliveryID, "old-2.rerun-1")
}

func TestReconcileAndScheduleDeliveriesKeepTheirOwnIDs(t *testing.T) {
	h := newHarness(t, nil)
	// 对账补建、定时触发的投递不是外来的：编号还按内容算，不带仓库前缀
	inserted, err := h.engine.insertReconciled(SourceAtomGit, reconcileKindPull, otherRepo, "7", pushHead,
		reconcileHeaderPullAtomGit, newOD("object_attributes", newOD("iid", int64(7))), "")
	wantNoError(t, "对账补建", err)
	wantBool(t, "补建了一条", inserted, true)
	want := reconcileID(SourceAtomGit, reconcileKindPull, otherRepo, "7", pushHead)
	wantEqual(t, "对账补建的编号", mustDelivery(t, h, want).DeliveryID, want)
	wantBool(t, "对账补建的编号是保留前缀", strings.HasPrefix(want, "recon-"), true)
	scheduled := h.engine.scheduleIDFor(SourceAtomGit, otherRepo, ciWorkflow, "0 * * * *")
	wantEqual(t, "定时触发的编号沿用原来的算法", scheduled, scheduleID(otherRepo, ciWorkflow, "0 * * * *"))
	wantBool(t, "定时触发的编号是保留前缀", strings.HasPrefix(scheduled, "schedule-"), true)
	// 保留前缀的规则不变：外来的投递不许用
	wantBool(t, "recon- 开头仍然保留", reservedDeliveryID("recon-1234"), true)
	wantBool(t, "schedule- 开头仍然保留", reservedDeliveryID("schedule-1234"), true)
	wantBool(t, "带仓库的编号不在保留之列", reservedDeliveryID(scopedDeliveryID(SourceAtomGit, otherRepo, "d-1")), false)
}

// deliveryIDTextOK：编号里的每个字符都是控制面放行的。
func deliveryIDTextOK(id string) bool {
	for _, r := range id {
		if !deliveryIDOK(r) {
			return false
		}
	}
	return len(id) > 0
}

func TestScopedDeliveryIDStaysWithinWhatTheControlPlaneAccepts(t *testing.T) {
	long := strings.Repeat("a", 200)
	cases := []struct{ name, provider, repo, id string }{
		{"普通的仓库", "atomgit", otherRepo, "d-1"},
		{"仓库大小写不同", "atomgit", "OHPCD-DEMO/Other", "d-1"},
		{"另一个平台上的同名仓库", "github", otherRepo, "d-1"},
		{"很长的仓库名", "atomgit", "x/" + long + "1", "d-1"},
		{"很长的仓库名，只有最后一个字符不同", "atomgit", "x/" + long + "2", "d-1"},
		{"仓库名里有空格和冒号", "atomgit", "x/odd repo:name", "d-1"},
		{"仓库名清洗后与上一行相同", "atomgit", "x/odd repo-name", "d-1"},
		{"很长的投递编号", "atomgit", otherRepo, long + "1"},
		{"很长的投递编号，只有最后一个字符不同", "atomgit", otherRepo, long + "2"},
		{"内容指纹做的编号", "github", otherRepo, "sha1-" + strings.Repeat("ab", 20)},
	}
	got := map[string]string{}
	for _, c := range cases {
		id := scopedDeliveryID(c.provider, c.repo, c.id)
		if !deliveryIDTextOK(id) {
			t.Errorf("%s：编号里有控制面不放行的字符: %q", c.name, id)
		}
		// 后面还要能接 -<序号>（见 InsertWebhookDelivery），所以留出几个字符
		if len(id) > deliveryIDMax-6 {
			t.Errorf("%s：编号 %d 个字符，太长", c.name, len(id))
		}
		got[c.name] = id
	}
	wantEqual(t, "普通的仓库", got["普通的仓库"], "atomgit/ohpcd-demo/other:d-1")
	wantEqual(t, "仓库大小写不同是同一个编号", got["仓库大小写不同"], got["普通的仓库"])
	if got["另一个平台上的同名仓库"] == got["普通的仓库"] {
		t.Error("两个平台上的同名仓库落成了同一个编号")
	}
	for _, pair := range [][2]string{
		{"很长的仓库名", "很长的仓库名，只有最后一个字符不同"},
		{"仓库名里有空格和冒号", "仓库名清洗后与上一行相同"},
		{"很长的投递编号", "很长的投递编号，只有最后一个字符不同"},
	} {
		if got[pair[0]] == got[pair[1]] {
			t.Errorf("%q 与 %q 落成了同一个编号 %q", pair[0], pair[1], got[pair[0]])
		}
	}
}

func TestWebhook_VeryLongDeliveryIDsThatCollideAreStillAccepted(t *testing.T) {
	rt, h, fk := newKeyServer(t)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	otherKey := keyUUID(25)
	fk.keys[otherKey] = activeKey(otherKey, otherRepo, testKeySecret)
	long := strings.Repeat("L", 200) // 控制面放行的最长编号

	wantEqual(t, "仓库 A 的第一次", postKeyedAs(t, rt, testKeyID, "Push Hook", long, pushBody(t, testRepo)),
		`{"status":"accepted","delivery_id":"`+long+`"}`)
	wantEqual(t, "仓库 B 用同一个编号", postKeyedAs(t, rt, otherKey, "Push Hook", long, pushBody(t, otherRepo)),
		`{"status":"accepted","delivery_id":"`+long+`"}`)
	wantEqual(t, "仓库 B 重发", postKeyedAs(t, rt, otherKey, "Push Hook", long, pushBody(t, otherRepo)),
		`{"status":"replay","delivery_id":"`+long+`"}`)

	rows, err := h.store.ListDeliveries(50)
	wantNoError(t, "读账本", err)
	wantEqual(t, "账本里的投递数", len(rows), 2)
	for _, row := range rows {
		if !deliveryIDTextOK(row.DeliveryID) || len(row.DeliveryID) > deliveryIDMax {
			t.Errorf("账本里的编号控制面不会收: %q（%d 个字符）", row.DeliveryID, len(row.DeliveryID))
		}
	}
}
