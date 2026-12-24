package sourcedirect

import (
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 决策的每个条件各有一条「只差它就不给」的用例，再加地址拼接与提交号格式。

const (
	testSHA   = "0123456789abcdef0123456789abcdef01234567"
	githubURL = "https://codeload.github.com/octo/demo/tar.gz/"
)

// pyDumpsForTest：source 对象在线上的写法（键序与有无都看得见）。
func pyDumpsForTest(t *testing.T, v *py.OD) string {
	t.Helper()
	text, err := py.Dumps(v)
	if err != nil {
		t.Fatalf("source 对象写不成 JSON：%v", err)
	}
	return text
}

// allOn：公开仓库、归档方式、其余条件全部成立。
func allOn() Input {
	return Input{
		Enabled: true, GroupEnabled: true, WorkerMinor: 12, Event: "push", SHA: testSHA,
		Repo: Repo{Provider: "github", Visibility: VisibilityPublic, Supported: true, Method: MethodArchive,
			ArchiveURLPrefix: githubURL},
	}
}

func TestDecidePublicArchiveGivesTheFullURL(t *testing.T) {
	d := Decide(allOn())
	if d == nil {
		t.Fatal("条件全部成立却没有给直连")
	}
	if d.Provider != "github" || d.Visibility != VisibilityPublic || d.Method != MethodArchive {
		t.Errorf("决策不对：%+v", d)
	}
	if want := githubURL + testSHA; d.URL != want {
		t.Errorf("地址 = %q，应为 %q", d.URL, want)
	}
	got := pyDumpsForTest(t, d.ClaimSource())
	const want = `{"mode":"direct","provider":"github","method":"archive","url":"` + githubURL + testSHA + `","fallback":"relay"}`
	if got != want {
		t.Errorf("认领应答里的 source = %s，应为 %s", got, want)
	}
}

// 提交号是大写的也转成小写再拼；前后带空白的不算（不替调用方修饰提交号）
func TestDecideLowercasesTheSHA(t *testing.T) {
	in := allOn()
	in.SHA = "0123456789ABCDEF0123456789ABCDEF01234567"
	if d := Decide(in); d == nil || d.URL != githubURL+testSHA {
		t.Errorf("大写提交号应转成小写后拼地址，得到 %+v", d)
	}
	for _, sha := range []string{" " + testSHA, testSHA + " ", testSHA + "\n"} {
		in.SHA = sha
		if d := Decide(in); d != nil {
			t.Errorf("提交号 %q 带着空白，不应直连，得到 %+v", sha, d)
		}
	}
}

// 提交号不是完整的 40 位十六进制就不给
func TestDecideRejectsMalformedSHA(t *testing.T) {
	for _, sha := range []string{"", "abc123", testSHA[:39], testSHA + "0", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
		"0x" + testSHA} {
		in := allOn()
		in.SHA = sha
		if d := Decide(in); d != nil {
			t.Errorf("提交号 %q 不合规，不应直连，得到 %+v", sha, d)
		}
	}
}

// 每个条件单独不成立：都不给
func TestDecideRefusesWhenOneConditionIsMissing(t *testing.T) {
	cases := []struct {
		name    string
		breakIt func(*Input)
	}{
		{"总开关关着", func(in *Input) { in.Enabled = false }},
		{"工位组没打开", func(in *Input) { in.GroupEnabled = false }},
		{"工位讲 1.0", func(in *Input) { in.WorkerMinor = 10 }},
		{"工位讲 1.1", func(in *Input) { in.WorkerMinor = 11 }},
		{"合并请求事件", func(in *Input) { in.Event = "pull_request" }},
		{"重建事件", func(in *Input) { in.Event = "rebuild" }},
		{"认不出的事件类型", func(in *Input) { in.Event = "something_new" }},
		{"没有事件类型", func(in *Input) { in.Event = "" }},
		{"公开 / 私有未知", func(in *Input) { in.Repo.Visibility = "" }},
		{"公开 / 私有是别的写法", func(in *Input) { in.Repo.Visibility = "internal" }},
		{"接入层说不能直连", func(in *Input) { in.Repo.Supported = false }},
		{"接入层没给取法", func(in *Input) { in.Repo.Method = "" }},
		{"接入层给的取法不认识", func(in *Input) { in.Repo.Method = "svn" }},
		{"归档地址前缀的主机名不在允许名单里", func(in *Input) { in.Repo.ArchiveURLPrefix = "https://evil.example/o/r/tar.gz/" }},
		{"归档地址前缀是回环地址", func(in *Input) { in.Repo.ArchiveURLPrefix = "https://127.0.0.1/o/r/tar.gz/" }},
		{"归档地址前缀不是 https", func(in *Input) { in.Repo.ArchiveURLPrefix = "http://codeload.github.com/o/r/tar.gz/" }},
		{"归档地址前缀带着用户名口令", func(in *Input) { in.Repo.ArchiveURLPrefix = "https://u:p@" + "codeload.github.com/o/r/tar.gz/" }},
		{"归档地址前缀带着端口", func(in *Input) { in.Repo.ArchiveURLPrefix = "https://codeload.github.com:443/o/r/tar.gz/" }},
		{"归档地址前缀是空的", func(in *Input) { in.Repo.ArchiveURLPrefix = "" }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			in := allOn()
			c.breakIt(&in)
			if d := Decide(in); d != nil {
				t.Errorf("不应直连，得到 %+v", d)
			}
		})
	}
}

// 讲 1.3 的工位同样可以得到直连（1.3 的工位按 1.2 的规矩读 source）
func TestDecideAcceptsProtocol13(t *testing.T) {
	in := allOn()
	in.WorkerMinor = 13
	if d := Decide(in); d == nil {
		t.Error("讲 1.3 的工位应可以得到直连")
	}
}

// 允许名单里的事件类型
func TestDirectEvent(t *testing.T) {
	for _, event := range []string{"push", "workflow_dispatch", "schedule"} {
		if !DirectEvent(event) {
			t.Errorf("事件类型 %q 应允许直连", event)
		}
	}
	for _, event := range []string{"pull_request", "rebuild", "tag_push", "Push", "push ", ""} {
		if DirectEvent(event) {
			t.Errorf("事件类型 %q 不应直连", event)
		}
	}
}

// 私有仓库：给直连但不给地址（工位换限时地址），应答里没有 url 这个键
func TestDecidePrivateGivesNoURL(t *testing.T) {
	in := allOn()
	in.Repo.Visibility = VisibilityPrivate
	in.Repo.ArchiveURLPrefix = "" // 私有仓库的地址带凭据，接入层不在这里给前缀
	d := Decide(in)
	if d == nil {
		t.Fatal("私有仓库（接入层说能直连）应给直连")
	}
	if d.URL != "" {
		t.Errorf("私有仓库不应给地址，得到 %q", d.URL)
	}
	got := pyDumpsForTest(t, d.ClaimSource())
	const want = `{"mode":"direct","provider":"github","method":"archive","fallback":"relay"}`
	if got != want {
		t.Errorf("认领应答里的 source = %s，应为 %s", got, want)
	}
}

// 私有仓库只有归档一种取法：接入层答成 git 时不给直连（工位没有带凭据的地址可取）
func TestDecidePrivateNeedsTheArchiveMethod(t *testing.T) {
	in := allOn()
	in.Repo.Visibility = VisibilityPrivate
	in.Repo.Method = MethodGit
	in.Repo.GitURL = "https://github.com/octo/demo.git"
	if d := Decide(in); d != nil {
		t.Errorf("私有仓库的取法不是归档时不该直连，得到 %+v", d)
	}
	in.Repo.Method = MethodArchive
	if d := Decide(in); d == nil {
		t.Error("私有仓库、取法是归档时应给直连")
	}
}

// git 方式（AtomGit 的公开仓库）：地址就是接入层给的仓库地址
func TestDecideGitMethodUsesTheRepositoryURL(t *testing.T) {
	in := allOn()
	in.Repo = Repo{Provider: "atomgit", Visibility: VisibilityPublic, Supported: true, Method: MethodGit,
		GitURL: "https://atomgit.com/octo/demo.git"}
	d := Decide(in)
	if d == nil || d.Method != MethodGit || d.URL != "https://atomgit.com/octo/demo.git" {
		t.Fatalf("git 方式的决策不对：%+v", d)
	}
	in.Repo.GitURL = "https://atomgit.com.evil.example/octo/demo.git"
	if d := Decide(in); d != nil {
		t.Errorf("仓库地址的主机名不在允许名单里，不应直连，得到 %+v", d)
	}
}

// 地址前缀末尾有没有斜杠都行
func TestDecideAcceptsPrefixWithOrWithoutTrailingSlash(t *testing.T) {
	in := allOn()
	in.Repo.ArchiveURLPrefix = "https://codeload.github.com/octo/demo/tar.gz"
	if d := Decide(in); d == nil || d.URL != githubURL+testSHA {
		t.Errorf("前缀末尾没有斜杠也应拼出同一个地址，得到 %+v", d)
	}
}

// 允许名单：四个主机名，不分大小写，带端口的不算
func TestHostAllowed(t *testing.T) {
	for _, host := range []string{"github.com", "codeload.github.com", "atomgit.com", "gitcode.com", "GitHub.com", "CODELOAD.GITHUB.COM"} {
		if !HostAllowed(host) {
			t.Errorf("主机名 %q 应在允许名单里", host)
		}
	}
	for _, host := range []string{"", "github.com:443", "www.github.com", "github.com.", "api.github.com", "127.0.0.1", "localhost"} {
		if HostAllowed(host) {
			t.Errorf("主机名 %q 不应在允许名单里", host)
		}
	}
}

// 地址：https、不带用户名口令、主机名在名单里；查询串与片段原样保留
func TestURLAllowed(t *testing.T) {
	for _, raw := range []string{
		"https://codeload.github.com/octo/demo/tar.gz/" + testSHA,
		"https://codeload.github.com/octo/demo/legacy.tar.gz/refs/heads/main?token=abc.def-ghi",
		"https://atomgit.com/octo/demo.git",
		"https://github.com/octo/demo/archive/" + testSHA + ".tar.gz",
	} {
		if !URLAllowed(raw) {
			t.Errorf("地址 %q 应当允许", raw)
		}
	}
	for _, raw := range []string{
		"", "codeload.github.com/x", "http://codeload.github.com/x", "https://u:p@" + "codeload.github.com/x",
		"https://codeload.github.com:443/x", "https://evil.example/x", "https://127.0.0.1/x", "https://[::1]/x",
		"https://codeload.github.com.evil.example/x", "https://user@codeload.github.com/x", "ftp://github.com/x",
		"https:///x", "https://github.com/x\n",
	} {
		if URLAllowed(raw) {
			t.Errorf("地址 %q 不应当允许", raw)
		}
	}
}
