package runs

// 作业结果里的注解（PROTOCOL §3.13）。Runner 在结果文件里交回的 annotations / annotations_dropped 在入库前
// 整理一遍：Runner 交回的内容按不可信输入对待——等级、条数、长度、行列以这里的规则为准，整理不过的条目不存、
// 条数计入 annotations_dropped。上限与 Runner 相同。入库上限（_bounded）的那一步在 service.go 里。

import (
	"encoding/json"
	"math/big"
	"slices"
	"strconv"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	// MaxAnnotations：MAX_ANNOTATIONS——每个作业至多存这么多条注解。
	MaxAnnotations = 50
	// MaxAnnotationChars：MAX_ANNOTATION_CHARS——说明与代码至多这么多字符。
	MaxAnnotationChars = 4096
	// MaxAnnotationFieldChars：MAX_ANNOTATION_FIELD_CHARS——路径与标题至多这么多字符。
	MaxAnnotationFieldChars = 1024
)

// AnnotationLevels：ANNOTATION_LEVELS——等级只认这三种。
var AnnotationLevels = []string{"notice", "warning", "failure"}

// AnnotationSources：ANNOTATION_SOURCES——来源只认这三种。
var AnnotationSources = []string{"command", "matcher", "runner"}

// annotationKeys：_ANNOTATION_KEYS——结果里与注解有关的两个键。
var annotationKeys = []string{"annotations", "annotations_dropped"}

// annotationInt：_annotation_int——行列号、步骤号、丢弃数：只认整数（Python 里布尔值也算整数，不算数）。
// 给出的是这个整数的十进制写法（不限位数）；不是整数时 ok 为假。
func annotationInt(value any) (json.Number, bool) {
	switch x := value.(type) {
	case bool:
		return "", false
	case json.Number:
		if py.IsFloatLiteral(x.String()) {
			return "", false // 1.0 / 1e3 在 Python 那边解析出来是浮点，不是整数
		}
		return x, true
	case *big.Int:
		return json.Number(x.String()), true
	case int:
		return json.Number(strconv.Itoa(x)), true
	case int64:
		return json.Number(strconv.FormatInt(x, 10)), true
	}
	return "", false
}

// annotationBig：同 annotationInt，给出可以做加减的整数值。
func annotationBig(value any) (*big.Int, bool) {
	n, ok := annotationInt(value)
	if !ok {
		return nil, false
	}
	b, ok := new(big.Int).SetString(n.String(), 10)
	return b, ok
}

// annotationText：_annotation_text——注解里的文字：只认非空字符串，超过上限的截断（按字符）。
func annotationText(value any, limit int) (string, bool) {
	s, ok := value.(string)
	if !ok || s == "" {
		return "", false
	}
	return py.Trunc(s, limit), true
}

// tidyAnnotation：_tidy_annotation——一条注解的入库写法；不是注解、等级不认识、说明不是文字的 ok 为假。
// 字段的顺序照协议：等级、说明、文件、行、列、标题、代码、步骤、来源。
func tidyAnnotation(item any) (*py.OD, bool) {
	d, ok := item.(*py.OD)
	if !ok {
		return nil, false
	}
	level, ok := odGet(d, "annotation_level").(string)
	if !ok || !slices.Contains(AnnotationLevels, level) {
		return nil, false
	}
	message, ok := odGet(d, "message").(string)
	if !ok {
		return nil, false
	}
	out := py.NewOD("annotation_level", level, "message", py.Trunc(message, MaxAnnotationChars))
	if path, ok := annotationText(odGet(d, "path"), MaxAnnotationFieldChars); ok {
		out.Set("path", path)
	}
	if start, ok := annotationInt(odGet(d, "start_line")); ok {
		out.Set("start_line", start)
		// 同 actions/runner：没有起始行的时候列不成立；结束行、结束列只在有起始的时候才留着
		for _, name := range []string{"end_line", "start_column", "end_column"} {
			if n, ok := annotationInt(odGet(d, name)); ok {
				out.Set(name, n)
			}
		}
	}
	for _, field := range []struct {
		name  string
		limit int
	}{{"title", MaxAnnotationFieldChars}, {"code", MaxAnnotationChars}} {
		if value, ok := annotationText(odGet(d, field.name), field.limit); ok {
			out.Set(field.name, value)
		}
	}
	if step, ok := annotationBig(odGet(d, "step")); ok && step.Sign() >= 0 {
		out.Set("step", json.Number(step.String()))
	}
	if source, ok := odGet(d, "source").(string); ok && slices.Contains(AnnotationSources, source) {
		out.Set("source", source)
	}
	return out, true
}

// odWithout：{k: v for k, v in od.items() if k not in drop}——保持键序。
func odWithout(od *py.OD, drop []string) *py.OD {
	out := py.NewOD()
	for _, key := range od.Keys {
		if !slices.Contains(drop, key) {
			out.Set(key, od.Vals[key])
		}
	}
	return out
}

// tidyAnnotations：_tidy_annotations——作业结果里的 annotations / annotations_dropped 两项整理成入库写法；
// 没有这两项的原样返回（同一个对象）。
//
// 整理不过的、超出上限的条目不存，条数计入 annotations_dropped；一条不剩时两项都不出现
// （与 Runner 的写法一致：有丢弃数就一定有留下的注解）。
func tidyAnnotations(result *py.OD) *py.OD {
	if !slices.Contains(result.Keys, "annotations") && !slices.Contains(result.Keys, "annotations_dropped") {
		return result
	}
	dropped := big.NewInt(0)
	if raw, ok := annotationBig(odGet(result, "annotations_dropped")); ok && raw.Sign() > 0 {
		dropped = raw
	}
	var kept []any
	if items, ok := odGet(result, "annotations").([]any); ok {
		for _, item := range items {
			tidy, isAnnotation := tidyAnnotation(item)
			if !isAnnotation || len(kept) >= MaxAnnotations {
				dropped.Add(dropped, big.NewInt(1))
				continue
			}
			kept = append(kept, tidy)
		}
	}
	out := odWithout(result, annotationKeys)
	if len(kept) > 0 {
		out.Set("annotations", kept)
		if dropped.Sign() > 0 {
			out.Set("annotations_dropped", json.Number(dropped.String()))
		}
	}
	return out
}
