package ingress

// 错误类型：与 Python 版的异常类一一对应——引擎按「是哪一类」决定重试还是放弃，账本里的原因串
// 也按类名开头（`ControlError: …` / `ForgeError: …`），与 Python 版写进账本的是同一种记法。

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// ForgeError：托管平台这一侧出了错（由引擎决定重试还是放弃）。Status=0 表示没拿到 HTTP 响应。
type ForgeError struct {
	Status int
	What   string
}

func (e *ForgeError) Error() string {
	if e.Status != 0 {
		return e.What + ": HTTP " + strconv.Itoa(e.Status)
	}
	return e.What
}

// rateLimited：平台回了 429，并且用 Retry-After 说了等多久。它还是一个 ForgeError（Status 429）——引擎的
// 退避重试不看它；按提交取源码包的接口把那句话取出来透传给调用方（见 writeArchiveError）。
type rateLimited struct {
	*ForgeError
	RetryAfter string
}

func (e *rateLimited) Unwrap() error { return e.ForgeError }

// ControlError：控制面这一侧出了错。Status=0 表示没拿到 HTTP 响应（连不上 / 超时 / 响应不是 JSON）。
// Err 是控制面信封里的 error 对象（或一段文字）。
type ControlError struct {
	Status int
	Err    any
}

func (e *ControlError) Error() string {
	return "控制面 HTTP " + strconv.Itoa(e.Status) + ": " + trunc(pyText(e.Err), 300)
}

// pyText：Python 的 str()（给错误对象用）。字符串原样；字典 / 列表按 repr 的形状（单引号）。
func pyText(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case map[string]any, []any:
		return pyRepr(x)
	}
	return pyStr(v)
}

// logErrorMax：错误的文字写进日志时最多留这么多字符。
const logErrorMax = 200

// logError：错误写进日志时用的文字。上游的报错原文——尤其是控制面在错误应答里带回的 error 对象——
// 是对方给的，接入层管不了里面有什么：可能带回接入层不知道的秘密，也可能带着控制字符、换行，或者长得出奇。所以
// 进日志的只有「类别 + 简短摘要」：错误的类别照旧在开头（控制面的错带着 HTTP 状态，如「控制面 HTTP 503: …」），
// 后面是原文收过一遍的开头一段（见 logText）。日志器只遮蔽接入层自己登记过的密钥，别的秘密靠这里不整段带进来。
// 账本里记的原因（reasonOf）不经过这里：那一份与 Python 版一致，是给调用方看的。
func logError(err error) string {
	if err == nil {
		return ""
	}
	return logText(err.Error())
}

// logText：一段对方给的文字写进日志之前收一遍：
//   - 控制字符和看不见的格式字符（零宽字符、双向覆盖……）去掉；空白（包括换行）折成一个空格——不然对方的一段
//     文字就能在日志里冒出好几行、或者把后面的内容倒过来写；
//   - 最多 logErrorMax 个字符，超出的截掉，末尾加省略号。
func logText(text string) string {
	var b strings.Builder
	space := false
	for _, r := range strings.ToValidUTF8(text, "\uFFFD") {
		if unicode.IsSpace(r) {
			space = b.Len() > 0 // 开头的空白不留
			continue
		}
		if !unicode.IsPrint(r) {
			continue
		}
		if space {
			b.WriteByte(' ')
			space = false
		}
		b.WriteRune(r)
	}
	out := []rune(b.String())
	if len(out) > logErrorMax {
		out = append(out[:logErrorMax-1], '…')
	}
	return string(out)
}

// ValueError：入参不对（手动触发时的参数校验）。类型在 internal/py（Python 的 ValueError），这里只是别名。
type ValueError = py.ValueError

// KeyError：控制面返回里缺了必需的键（与 Python 的 KeyError 同类：算可重试——下一次可能就有）。
type KeyError struct{ Key string }

func (e *KeyError) Error() string { return "'" + e.Key + "'" }

// OSError：本地文件读写失败（可重试）。
type OSError struct{ Err error }

func (e *OSError) Error() string { return e.Err.Error() }
func (e *OSError) Unwrap() error { return e.Err }

// internalError（类型在 internal/py）：没预料的错（小库写失败、控制面返回了离谱的形状……）。
// 相当于没被接住的异常：只让这一条投递 / run 失败，不重试。
// 账本里记成 `internal_error: {类名}: {内容}`。

// asInternal：把一个 error 记成没预料的错（类名取 error 的类型名）；已经是 internalError 的原样返回。
func asInternal(err error) *internalError {
	var ie *internalError
	if errors.As(err, &ie) {
		return ie
	}
	return &internalError{Kind: classOf(err), Msg: err.Error()}
}

// recovered：把 recover() 拿到的值记成没预料的错。panic 的是 error 就按它记；别的值（字符串、
// 运行时的 nil 解引用……）类名取值的类型。
func recovered(r any) *internalError {
	if err, ok := r.(error); ok {
		return asInternal(err)
	}
	return &internalError{Kind: typeName(r), Msg: fmt.Sprint(r)}
}

// internalReason：投递账本里「没预料的错」的原因串。
func internalReason(err error) string {
	var ie *internalError
	if errors.As(err, &ie) {
		return trunc("internal_error: "+ie.Kind+": "+ie.Msg, maxReason)
	}
	return trunc("internal_error: "+classOf(err)+": "+err.Error(), maxReason)
}

func typeName(v any) string {
	name := fmt.Sprintf("%T", v)
	name = strings.TrimPrefix(name, "*")
	if i := strings.LastIndex(name, "."); i >= 0 {
		name = name[i+1:]
	}
	return name
}

// classOf：异常的类名（Python 的 type(exc).__name__）。
func classOf(err error) string {
	var fe *ForgeError
	var ce *ControlError
	var ve *ValueError
	var ke *KeyError
	var oe *OSError
	var ie *internalError
	switch {
	case errors.As(err, &fe):
		return "ForgeError"
	case errors.As(err, &ce):
		return "ControlError"
	case errors.As(err, &ve):
		return "ValueError"
	case errors.As(err, &ke):
		return "KeyError"
	case errors.As(err, &oe):
		return "OSError"
	case errors.As(err, &ie):
		return "internalError"
	}
	return typeName(err)
}

// retryable：这类错等一等再试可能就好了。
func retryable(err error) bool {
	var ve *ValueError
	return upstream(err) || errors.As(err, &ve)
}

// upstream：上游（托管平台 / 控制面 / 本地文件）出了错——手动触发接口对这一类回 502。
// ValueError 不在内：那是调用方的参数不对（400）。
func upstream(err error) bool {
	var fe *ForgeError
	var ce *ControlError
	var ke *KeyError
	var oe *OSError
	return errors.As(err, &fe) || errors.As(err, &ce) || errors.As(err, &ke) ||
		errors.As(err, &oe)
}
