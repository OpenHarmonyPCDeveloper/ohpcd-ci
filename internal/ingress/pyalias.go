package ingress

// Python 语义的辅助代码在 internal/py（接入层与控制面共用）；这里用别名把接入层里用的小写名字接到那个包的导出名上，
// 调用点与测试里只有跨包必须导出的字段 / 方法名（Kind / Msg / Pos / Keys / Vals / Wall / Set / Get …）用的是大写。

import "github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"

type (
	encOpts       = py.EncOpts
	internalError = py.InternalError
	od            = py.OD
	pyDT          = py.DT
	pyJSONError   = py.JSONError
	pyObj         = py.Custom
	tooDeepErr    = py.TooDeepErr
)

var (
	asInt64                = py.AsInt64
	asString               = py.AsString
	byteAt                 = py.ByteAt
	compactJSON            = py.CompactJSON
	daysInMonth            = py.DaysInMonth
	decodeJSON             = py.DecodeJSON
	decodeJSONChecked      = py.DecodeJSONChecked
	decodeJSONCheckedLimit = py.DecodeJSONCheckedLimit
	decodeJSONLimit        = py.DecodeJSONLimit
	decodeJSONOrderedLimit = py.DecodeJSONOrderedLimit
	decodeJSONOrdered      = py.DecodeJSONOrdered
	decodeJSONText         = py.DecodeJSONText
	decodeJSONTextOrdered  = py.DecodeJSONTextOrdered
	decodeJSONTextChecked  = py.DecodeJSONTextChecked
	decodeText             = py.DecodeText
	decodeUTF16            = py.DecodeUTF16
	decodeUTF32            = py.DecodeUTF32
	decodeUTF8             = py.DecodeUTF8
	detectEncoding         = py.DetectEncoding
	encodeUTF8             = py.EncodeUTF8
	errIntOverflow         = py.ErrIntOverflow
	errJSONTooDeep         = py.ErrJSONTooDeep
	errNotUTF8             = py.ErrNotUTF8
	findSeparator          = py.FindSeparator
	floatToInt             = py.FloatToInt
	floorDivMod            = py.FloorDivMod
	fractionCorrection     = py.FractionCorrection
	fromISO                = py.FromISO
	hexDigit               = py.HexDigit
	hexValue               = py.HexValue
	isCSpace               = py.IsCSpace
	isDigitByte            = py.IsDigitByte
	isFloatLiteral         = py.IsFloatLiteral
	isHex                  = py.IsHex
	isHex4                 = py.IsHex4
	// FastAPI 认不认这个 Content-Type 是 JSON；没有 Content-Type 的情况调用方自己处理（缺省不当 JSON）
	isJSONContentType = py.IsJSONContentType
	isLeapYear        = py.IsLeapYear
	isPySpace         = py.IsSpace
	isWTF8Surrogate   = py.IsWTF8Surrogate
	isoWeek1Monday    = py.IsoWeek1Monday
	latin1String      = py.Latin1String
	list              = py.List
	newOD             = py.NewOD
	normalizeDSU      = py.NormalizeDSU
	normalizePair     = py.NormalizePair
	obj               = py.Obj
	or                = py.Or
	ordToYMD          = py.OrdToYmd
	parseDigits       = py.ParseDigits
	parseHMSF         = py.ParseHMSF
	parseISODate      = py.ParseISODate
	parseISOTime      = py.ParseISOTime
	parseTime         = py.ParseTime
	parseTimeDT       = py.ParseTimeDT
	pyDecimalDigit    = py.DecimalDigit
	pyDumps           = py.Dumps
	pyDumpsSeps       = py.DumpsSeps
	pyEq              = py.Eq
	pyFloatRepr       = py.FloatRepr
	pyInt             = py.Int
	pyIntFromString   = py.IntFromString
	pyIntSyntax       = py.IntSyntax
	pyInvalidInt      = py.InvalidInt
	pyIsEmpty         = py.IsEmpty
	pyLen             = py.Len
	pyNumberStr       = py.NumberStr
	pyParseFloat      = py.ParseFloat
	pyParseInt        = py.ParseInt
	pyQuote           = py.Quote
	pyRepr            = py.Repr
	pyReprStr         = py.ReprStr
	pyRunes           = py.Runes
	pyStr             = py.Str
	pyString          = py.String
	pyStrip           = py.Strip
	pyTypeName        = py.TypeName
	pyUTF8Replace     = py.UTF8Replace
	pyUnquoteASCII    = py.UnquoteASCII
	pyUnquoteLatin1   = py.UnquoteLatin1
	pyWeekday         = py.Weekday
	queryParam        = py.QueryParam
	recursionError    = py.RecursionError
	spacedJSON        = py.SpacedJSON
	splitLines        = py.SplitLines
	strp              = py.Strp
	trunc             = py.Trunc
	truthy            = py.Truthy
	utf8Subpart       = py.UTF8Subpart
	wrapTooDeep       = py.WrapTooDeep
	writeRune         = py.WriteRune
	ymdToOrd          = py.YmdToOrd
)

const (
	jsonDepthLimit = py.JSONDepthLimit
	pyMaxStrDigits = py.MaxStrDigits
)
