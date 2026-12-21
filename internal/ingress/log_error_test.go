package ingress

// 上游的报错原文写进日志之前先收一遍。
//
// 控制面在错误应答里带回的 error 对象是对方给的，接入层管不了里面有什么。应答里不回给调用方这件事由
// security_s07_test.go 钉住；这里管的是日志：进日志的只有类别和一段简短摘要，不带控制字符和换行，长度有上限。

import (
	"bytes"
	"errors"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

func TestLogError_KeepsTheClassAndAShortSummary(t *testing.T) {
	// 短而干净的原文照旧：排查时要的就是它
	wantEqual(t, "控制面的错", logError(&ControlError{Status: 503, Err: "模拟控制面不可用"}), "控制面 HTTP 503: 模拟控制面不可用")
	wantEqual(t, "平台的错", logError(&ForgeError{Status: 500, What: "GET /repos/x/y/contents"}), "GET /repos/x/y/contents: HTTP 500")
	wantEqual(t, "本地的错", logError(&OSError{Err: errors.New("open ci.yml: permission denied")}), "open ci.yml: permission denied")
	wantEqual(t, "没有错误", logError(nil), "")

	// 长的只留开头一段：类别在最前面，后面最多 logErrorMax 个字符，截在字符边界上
	long := logError(&ControlError{Status: 503, Err: strings.Repeat("细节", 300)})
	wantBool(t, "类别在开头", strings.HasPrefix(long, "控制面 HTTP 503: 细节细节"), true)
	wantEqual(t, "留下的字符数", len([]rune(long)), logErrorMax)
	wantBool(t, "截短了", strings.HasSuffix(long, "…"), true)
	wantBool(t, "没有截在半个字符上", utf8.ValidString(long), true)
}

func TestLogText_RemovesWhatCouldForgeOrDisguiseALine(t *testing.T) {
	cases := []struct{ name, text, want string }{
		{"换行和制表符折成一个空格", "第一行\n\t第二行", "第一行 第二行"},
		{"控制字符去掉", " boom \x1b[31m\x07", "boom [31m"},
		{"看不见的格式字符去掉（双向覆盖、零宽字符）", "\u202e倒着写\u200b", "倒着写"},
		{"首尾的空白不留、中间的只留一个", "  a   b  ", "a b"},
		{"不是合法 UTF-8 的字节换成替换字符", "坏\xff字节", "坏\uFFFD字节"},
		{"中文和常见的符号照旧", "控制面说：仓库 'x/y' 不存在（404）", "控制面说：仓库 'x/y' 不存在（404）"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { wantEqual(t, "收过的样子", logText(c.text), c.want) })
	}
	// 长度按字符数算：全是汉字时也不会截在半个字符上
	got := logText(strings.Repeat("错", logErrorMax+20))
	wantEqual(t, "字符数", len([]rune(got)), logErrorMax)
	wantBool(t, "末尾是省略号", strings.HasSuffix(got, "…"), true)
	wantBool(t, "还是合法的 UTF-8", utf8.ValidString(got), true)
}

// noisyUpstream：控制面带回来的报错原文——长得超出上限，还夹着换行和控制字符，想在日志里冒出一行。
const noisyUpstream = "boom\n2030-01-01T00:00:00.000Z INFO 这一行是控制面的报错原文冒出来的\n\x1b[31m" +
	"结尾很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长"

// wantSingleLineLogs：日志缓冲区里的每一行都是日志器自己写的（都以时间戳开头）——报错原文没有另起一行。
func wantSingleLineLogs(t *testing.T, logs *bytes.Buffer) {
	t.Helper()
	for i, line := range strings.Split(strings.TrimSuffix(logs.String(), "\n"), "\n") {
		if len(line) < 24 || line[4] != '-' || line[10] != 'T' || line[23] != 'Z' {
			t.Errorf("日志第 %d 行不是日志器写的：%q", i+1, trunc(line, 160))
		}
	}
}

func TestAdminEndpoint_LogsAShortSummaryOfTheControlPlaneError(t *testing.T) {
	rt, h, logs := s07Runtime(t)
	feedFixture(t, h, "push", "push-1")
	tick(t, h) // 这一条正常建成 run；接下来控制面出错
	h.control.rejectWith = &ControlError{Status: 500, Err: noisyUpstream}

	rec := rerunCall(t, rt, "push-1", nil)
	wantBody(t, "应答里只有错误码", rec, http.StatusBadGateway, `{"detail":"control_error"}`)
	out := logs.String()
	if !strings.Contains(out, `"error":"控制面 HTTP 500: boom 2030-01-01T00:00:00.000Z INFO 这一行是控制面的报错原文冒出来的`) {
		t.Errorf("日志里没有报错原文的摘要：%s", trunc(out, 600))
	}
	if strings.Contains(out, "结尾很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长") {
		t.Errorf("日志里带着整段原文：%s", trunc(out, 600))
	}
	wantSingleLineLogs(t, logs)
}

func TestEngine_LogsAShortSummaryWhenADeliveryFails(t *testing.T) {
	h := newHarness(t, nil)
	var logs bytes.Buffer
	h.engine.log = logx.New(&logs, logx.Warn, nil)
	h.control.rejectWith = &ControlError{Status: 503, Err: noisyUpstream}
	feedFixture(t, h, "push", "push-2")
	tick(t, h)

	// 日志里的原因只有一行、只有开头一段
	out := logs.String()
	if !strings.Contains(out, `"reason":"ControlError: 控制面 HTTP 503: boom 2030-01-01T00:00:00.000Z INFO 这一行是控制面的报错原文冒出来的`) {
		t.Errorf("日志里没有原因的摘要：%s", trunc(out, 600))
	}
	if strings.Contains(out, "结尾很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长很长") {
		t.Errorf("日志里带着整段原文：%s", trunc(out, 600))
	}
	wantSingleLineLogs(t, &logs)

	// 账本里记的原因不经过这道收束：还是原来的整段，调用方在接口里看到的也是它
	row := mustDelivery(t, h, "push-2")
	wantEqual(t, "投递的状态", row.State, "retry")
	wantBool(t, "账本里的原因保留换行", strings.Contains(deref(row.Reason), "\n"), true)
	wantBool(t, "账本里的原因是整段", strings.HasSuffix(deref(row.Reason), "很长很长很长很长很长"), true)
}
