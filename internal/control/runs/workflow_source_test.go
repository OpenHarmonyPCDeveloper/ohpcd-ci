package runs

// job.source（工位按任务取源码包）与 on.schedule[].timezone（定时触发的时区键）：Python 单测
// 原实现的单元测试里对应三个用例的移植。与 Python 的逐项对照在 golden_source_test.go。

import (
	"math/big"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

func TestWorkflowJobSourceNamesTheCommitThisBuildRunsOn(t *testing.T) {
	push := newDict("event_name", "push", "ref", "refs/heads/main", "sha", strings.Repeat("a", 40),
		"repository", "ohpcd/demo")
	wantJSON(t, "job_source(push, available=True)", JobSource(push, true), newDict(
		"available", true, "repository", "ohpcd/demo", "ref", "refs/heads/main", "sha", strings.Repeat("a", 40),
	))
	// 合并请求：事件级没有 ref → 头提交所在的分支；仓库是目标仓库（同 GitHub 的 github.repository），
	// 不取载荷里的 fork 仓库名——载荷可以伪造，而取源码会带着平台令牌去那个仓库
	pull := newDict(
		"event_name", "pull_request",
		"sha", strings.Repeat("B", 40),
		"repository", "ohpcd/demo",
		"head_ref", "feat/x",
		"event", newDict("pull_request", newDict("number", big.NewInt(7),
			"head", newDict("repo", newDict("full_name", "someone/else")))),
	)
	wantJSON(t, "job_source(pull, available=True)", JobSource(pull, true), newDict(
		"available", true, "repository", "ohpcd/demo", "ref", "refs/heads/feat/x", "sha", strings.Repeat("B", 40),
	))
	// 给不出源码包的两种情况：没配接入层；事件没带提交号
	if got := dGet(JobSource(push, false), "available"); got != false {
		t.Errorf("没配接入层时 available = %v，应为 false", got)
	}
	noSHA := push.Copy()
	if err := noSHA.Set("sha", ""); err != nil {
		t.Fatalf("把提交号置空：%v", err)
	}
	if got := dGet(JobSource(noSHA, true), "available"); got != false {
		t.Errorf("事件没带提交号时 available = %v，应为 false", got)
	}
}

// Python：test_job_source_carries_the_platform_when_given（job_source 的 provider）。
func TestWorkflowJobSourceCarriesThePlatformOnlyWhenGiven(t *testing.T) {
	push := newDict("event_name", "push", "ref", "refs/heads/main", "sha", strings.Repeat("a", 40),
		"repository", "ohpcd/demo")
	// 平台给了才写这个键，排在最后；其余四个键与不带平台时一字不差
	wantJSON(t, "job_source(push, available=True, provider=github)", JobSourceFor(push, true, "github"), newDict(
		"available", true, "repository", "ohpcd/demo", "ref", "refs/heads/main", "sha", strings.Repeat("a", 40),
		"provider", "github",
	))
	wantJSON(t, "job_source(push, available=True, provider=空串)", JobSourceFor(push, true, ""), JobSource(push, true))
	// 平台不影响 available：事件没带提交号时照旧取不到
	noSHA := push.Copy()
	if err := noSHA.Set("sha", ""); err != nil {
		t.Fatalf("把提交号置空：%v", err)
	}
	if got := dGet(JobSourceFor(noSHA, true, "atomgit"), "available"); got != false {
		t.Errorf("事件没带提交号时 available = %v，应为 false", got)
	}
}

func TestWorkflowPayloadCarriesJobPositionOnlyWhenGiven(t *testing.T) {
	// job.position 只给控制面认领任务时排序用：给了才写，是整数；不给时载荷里没有这个键
	w := compileText(t, helloWorkflow)
	plain, err := BuildTaskPayload(w.Jobs[1], unitGithub(), NewDict(), nil)
	if err != nil {
		t.Fatalf("build_task_payload：%v", err)
	}
	plainJob, ok := dGet(plain, "job").(*Dict)
	if !ok {
		t.Fatalf("payload.job 不是对象：%s", canonJSON(dGet(plain, "job")))
	}
	if plainJob.Has("position") {
		t.Fatalf("没给序号时载荷里出现了 position：%s", canonJSON(plainJob))
	}
	position := int64(3)
	given, err := BuildTaskPayloadWith(w.Jobs[1], unitGithub(), NewDict(), nil, &PayloadExtras{Position: &position})
	if err != nil {
		t.Fatalf("build_task_payload(position=3)：%v", err)
	}
	givenJob, ok := dGet(given, "job").(*Dict)
	if !ok {
		t.Fatalf("payload.job 不是对象：%s", canonJSON(dGet(given, "job")))
	}
	// 序号是 Python 的 int（Go 这边整数写成 *big.Int；载荷经 json.dumps 落库后读回是整数）
	wantJSON(t, "job.position", dGet(givenJob, "position"), big.NewInt(3))
	// 除这个键之外，与不带序号的载荷一字不差
	wantJSON(t, "去掉 position 之后的 job", withoutKey(givenJob, "position"), dGet(plain, "job"))
	// 能进 JSONB：序列化再读回来还是同一个值（序号要能按 Python 的 json.dumps 写出去）
	text, err := DumpsJSON(given)
	if err != nil {
		t.Fatalf("载荷序列化：%v", err)
	}
	v, err := py.DecodeJSONOrdered([]byte(text))
	if err != nil {
		t.Fatalf("载荷读回：%v", err)
	}
	wantJSON(t, "载荷经 JSON 往返", FromJSON(v), given)
}

func TestWorkflowPayloadCarriesSourceOnlyWhenGiven(t *testing.T) {
	w := compileText(t, helloWorkflow)
	plain, err := BuildTaskPayload(w.Jobs[1], unitGithub(), NewDict(), nil)
	if err != nil {
		t.Fatalf("build_task_payload：%v", err)
	}
	plainJob, ok := dGet(plain, "job").(*Dict)
	if !ok {
		t.Fatalf("payload.job 不是对象：%s", canonJSON(dGet(plain, "job")))
	}
	if plainJob.Has("source") || plainJob.Has("actions_base_url") {
		t.Fatalf("没给源码信息时载荷里出现了 source / actions_base_url：%s", canonJSON(plainJob))
	}
	source := newDict("available", true, "repository", "ohpcd/demo", "ref", "refs/heads/main", "sha", strings.Repeat("a", 40))
	base := "https://github.com"
	given, err := BuildTaskPayloadWith(w.Jobs[1], unitGithub(), NewDict(), nil,
		&PayloadExtras{Source: source, ActionsBaseURL: &base})
	if err != nil {
		t.Fatalf("build_task_payload(source=…, actions_base_url=…)：%v", err)
	}
	givenJob, ok := dGet(given, "job").(*Dict)
	if !ok {
		t.Fatalf("payload.job 不是对象：%s", canonJSON(dGet(given, "job")))
	}
	wantJSON(t, "job.source", dGet(givenJob, "source"), source)
	if got := dGet(givenJob, "actions_base_url"); got != "https://github.com" {
		t.Errorf("job.actions_base_url = %v，想要 https://github.com", got)
	}
	// 除这两个键之外，与不带源码信息的载荷一字不差（验收规则也不变）
	rest := withoutKey(withoutKey(givenJob, "source"), "actions_base_url")
	wantJSON(t, "去掉 source 与 actions_base_url 之后的 job", rest, dGet(plain, "job"))
	wantJSON(t, "acceptance", dGet(given, "acceptance"), dGet(plain, "acceptance"))
	// 能进 JSONB：序列化再读回来还是同一个值
	text, err := DumpsJSON(given)
	if err != nil {
		t.Fatalf("载荷序列化：%v", err)
	}
	v, err := py.DecodeJSONOrdered([]byte(text))
	if err != nil {
		t.Fatalf("载荷读回：%v", err)
	}
	wantJSON(t, "载荷经 JSON 往返", FromJSON(v), given)
}

func TestWorkflowScheduleTimezoneMustBeAUsableIanaName(t *testing.T) {
	sched := unitEvent("name", "schedule")
	// 写了 timezone 也照样触发：到点没到点由接入层按这个时区判，这里只管写法对不对
	wantMatch(t, newDict("schedule", list(newDict("cron", "30 5 * * 1-5", "timezone", "America/New_York"))),
		sched, true, "cron_not_evaluated")
	for _, bad := range []any{"", "Local", 8, " Asia/Shanghai", "Asia//Shanghai", strings.Repeat("x", 65), "/Asia/Shanghai"} {
		_, _, err := MatchEvent(newDict("schedule", list(newDict("cron", "0 0 * * *", "timezone", bad))), sched)
		wantWfErr(t, err, "on.schedule.timezone 必须是 IANA 时区名")
	}
	// 写法对、但时区库里没有这个名字：有库的机器上要报出来（没有时区库时只查写法）
	for _, name := range []string{"Mars/Olympus_Mons", "UTC+8", "Etc/GMT+25"} {
		on := newDict("schedule", list(newDict("cron", "0 0 * * *", "timezone", name)))
		if tzDatabaseAvailable() {
			_, _, err := MatchEvent(on, sched)
			wantWfErr(t, err, "on.schedule.timezone 不是可用的时区："+name)
		} else {
			wantMatch(t, on, sched, true, "cron_not_evaluated")
		}
	}
	// cron 以外的别的键仍然不认
	_, _, err := MatchEvent(newDict("schedule", list(newDict("cron", "0 0 * * *", "interval", big.NewInt(5)))), sched)
	wantWfErr(t, err, "on.schedule 不认识的键：interval")
}
