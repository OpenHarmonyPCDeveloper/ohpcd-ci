package runs

// 金样回放：工作流级 concurrency（并发组）——写法的校验与建 run 时的求值。照录制时 concurrency /
// concurrency_settings 两段同样的调用方式再调一次 Go 版：输入是金样里记下的 Python 值（不经 YAML 文本）。

import (
	"encoding/json"
	"maps"
	"math/big"
	"os"
	"slices"
	"testing"
)

// replayConcurrency：_concurrency(raw) → to_dict()（没写就是 None；或错误）。
func replayConcurrency(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "concurrency", len(rows))
	defer c.done()
	for i, row := range rows {
		raw := fromTag(t, dGet(row, "raw"))
		c.run(row, i, "_concurrency "+canonJSON(dGet(row, "raw")), func() (any, error) {
			parsed, err := parseConcurrency(raw)
			if err != nil {
				return nil, err
			}
			if parsed == nil {
				return tagOf(nil), nil
			}
			return tagOf(parsed.ToDict()), nil
		})
	}
}

// replayConcurrencySettings：concurrency_settings(c, github=…, inputs=…) → (组名, 是否取消进行中的)；
// 没有并发组是 None。写法上不合法的，金样的 settings 里记的是写法校验的错。
func replayConcurrencySettings(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "concurrency_settings", len(rows))
	defer c.done()
	for i, row := range rows {
		raw := fromTag(t, dGet(row, "raw"))
		github, _ := fromTag(t, dGet(row, "github")).(*Dict)
		inputs, _ := fromTag(t, dGet(row, "inputs")).(*Dict)
		input := "concurrency_settings " + canonJSON(dGet(row, "raw")) + " github=" + canonJSON(dGet(row, "github"))
		c.run(dGet(row, "settings"), i, input, func() (any, error) {
			parsed, err := parseConcurrency(raw)
			if err != nil {
				return nil, err
			}
			group, cancel, err := ConcurrencySettings(parsed, github, inputs, nil)
			if err != nil {
				return nil, err
			}
			if parsed == nil {
				return tagOf(nil), nil
			}
			return tagOf(&Tuple{Items: []any{group, cancel}}), nil
		})
	}
}

// TestGoldenWorkflowConcurrencyLimits：并发组的上限与几个集合跟 Python 版相同（组名长度上限、
// queue: max 的排队上限、排队方式、表达式可用的上下文、认识的键）。
func TestGoldenWorkflowConcurrencyLimits(t *testing.T) {
	doc := loadGolden(t)
	limits, ok := dGet(doc, "concurrency_limits").(*Dict)
	if !ok {
		t.Fatal("金样里没有 concurrency_limits")
	}
	wantJSON(t, "并发组的常量", limits, newDict(
		"MAX_CONCURRENCY_GROUP_CHARS", big.NewInt(int64(MaxConcurrencyGroupChars)),
		"MAX_CONCURRENCY_QUEUE", big.NewInt(int64(MaxConcurrencyQueue)),
		"CONCURRENCY_QUEUE_MODES", &List{Items: strsToAny(concurrencyQueueModes)},
		"CONCURRENCY_ROOTS", &List{Items: strsToAny(slices.Sorted(maps.Keys(concurrencyRoots)))},
		"CONCURRENCY_KEYS", &List{Items: strsToAny(slices.Sorted(maps.Keys(concurrencyKeys)))},
	))
}

// TestGoldenAdmitInterval：放行循环的间隔与 Python 版录下来的值相同。这个值记在调度内核的金样里（Python 版与按登记
// 之前的 Go 版把放行循环放在调度内核的循环里）；金样在内核仓库里，四个仓库并列检出时读得到，别处（交叉测试的暂存目录、
// 单独检出的 CI 仓库）没有时跳过。
func TestGoldenAdmitInterval(t *testing.T) {
	const kernelGolden = "../../../../ohpcd-kernel/control/scheduler/testdata/python_golden.json"
	raw, err := os.ReadFile(kernelGolden)
	if err != nil {
		if os.IsNotExist(err) {
			t.Skip("读不到内核仓库里的金样，跳过：" + kernelGolden)
		}
		t.Fatalf("读调度内核的金样：%v", err)
	}
	var g struct {
		Constants struct {
			AdmitIntervalSeconds float64 `json:"ADMIT_INTERVAL_SECONDS"`
		} `json:"constants"`
	}
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatalf("调度内核的金样不是合法 JSON：%v", err)
	}
	if got := AdmitInterval.Seconds(); got != g.Constants.AdmitIntervalSeconds {
		t.Errorf("ADMIT_INTERVAL_SECONDS：Python 是 %v 秒，Go 是 %v 秒", g.Constants.AdmitIntervalSeconds, got)
	}
}
