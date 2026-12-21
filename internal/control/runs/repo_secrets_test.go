package runs

// 仓库密钥（Actions 的 secrets 上下文）在 runs 包里的几条规则（原实现的单元测试的中间几条）：
// 表达式里引用了哪些密钥、作业引用到的密钥名汇总、步骤的 if 不许直接引用 secrets。
// 名字 / 值 / 标签的规则在 domain 包（reposecrets_test.go）；租户凭证库不收 repo: 开头的标签在 credential 包。

import (
	"errors"
	"sort"
	"strings"
	"testing"
)

// namesIn：一段模板里引用到的密钥名（集合语义，排序后比较）。
func namesIn(t *testing.T, template string) []string {
	t.Helper()
	parts, err := ParseTemplate(template)
	if err != nil {
		t.Fatalf("parse_template(%q)：%v", template, err)
	}
	seen := map[string]bool{}
	for _, part := range parts {
		if part.Node == nil {
			continue
		}
		for _, name := range secretNamesInOrder(part.Node) {
			seen[name] = true
		}
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func wantNames(t *testing.T, what string, got, want []string) {
	t.Helper()
	if strings.Join(got, "\x00") != strings.Join(want, "\x00") {
		t.Errorf("%s 得到 %v，应为 %v", what, got, want)
	}
}

func TestSecretNamesInTemplates(t *testing.T) {
	wantNames(t, "secrets.token", namesIn(t, "${{ secrets.token }}"), []string{"token"})
	wantNames(t, "secrets['OTHER']", namesIn(t, "${{ secrets['OTHER'] }}"), []string{"OTHER"})
	wantNames(t, "两段表达式", namesIn(t, "a ${{ secrets.A }}/x/${{ secrets.b }} b ${{ secrets.A }}"), []string{"A", "b"})
	// 不是 secrets 下面的、或不带名字的，都不算
	wantNames(t, "env / github / 裸的 secrets", namesIn(t, "${{ env.TOKEN }}${{ github.token }}${{ secrets }}"), nil)
	// secrets.A.B：用到了名字 A
	wantNames(t, "secrets.A.B", namesIn(t, "${{ secrets.A.B }}"), []string{"A"})
	// 下标不是字面量字符串的（secrets[github.ref]）算不出名字：不计数
	wantNames(t, "secrets[github.ref]", namesIn(t, "${{ secrets[github.ref] }}"), nil)
	wantNames(t, "SECRETS.token", namesIn(t, "${{ SECRETS.token }}"), []string{"token"}) // 上下文名不分大小写
	wantNames(t, "不在 ${{ }} 里的文字", namesIn(t, "plain text, secrets.A is not an expression"), nil)

	// SecretNames 收进集合；同一个表达式里两个名字按出现的先后
	node, err := Parse("format('{0}{1}', secrets.B, secrets.A)")
	if err != nil {
		t.Fatalf("parse：%v", err)
	}
	into := map[string]bool{}
	SecretNames(node, into)
	if len(into) != 2 || !into["A"] || !into["B"] {
		t.Errorf("secret_names 得到 %v，应为 {A, B}", into)
	}
	wantNames(t, "一个表达式里的先后", secretNamesInOrder(node), []string{"B", "A"})
}

func TestReferencedSecretNamesScanEverywhereAndMergeCase(t *testing.T) {
	compiled := one(t, `  deploy:
    runs-on: ubuntu-latest
    env:
      TOKEN: ${{ secrets.deploy_token }}
      PLAIN: no-expression-here
    defaults:
      run:
        shell: bash
        working-directory: ${{ secrets.WORK_DIR }}
    outputs:
      note: "used ${{ secrets.DEPLOY_TOKEN }}"
    steps:
      - run: echo "${{ secrets['missing_one'] }}"
      - run: echo ${{ secrets.deploy_token }}
        env:
          STEP_ONLY: ${{ secrets.step_only }}
        with:
          input: ${{ secrets.with_me }}
      - run: echo secrets.not_an_expression
      - run: "broken ${{ secrets."
`)
	// 按第一次出现的先后；deploy_token 与 DEPLOY_TOKEN 是同一把，只算第一次的写法
	wantNames(t, "referenced_secret_names", ReferencedSecretNames(compiled.Jobs[0]),
		[]string{"deploy_token", "WORK_DIR", "missing_one", "step_only", "with_me"})
}

func TestReferencedSecretNamesIsEmptyWithoutReferences(t *testing.T) {
	compiled := one(t, `  build:
    runs-on: ubuntu-latest
    env:
      A: ${{ github.sha }}
    steps:
      - run: echo ${{ env.A }}
      - run: echo secrets.X
`)
	if got := ReferencedSecretNames(compiled.Jobs[0]); len(got) != 0 {
		t.Errorf("referenced_secret_names 得到 %v，应为空", got)
	}
}

func TestStepIfMayNotReferenceSecrets(t *testing.T) {
	for _, condition := range []string{
		"${{ secrets.A }}", "${{ secrets.A != '' }}", "${{ always() && secrets.DEPLOY }}",
		"${{ secrets['A'] == 'x' || success() }}", "secrets.A != ''", "secrets.A",
	} {
		_, err := tryOne("  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo one\n" +
			"      - run: echo two\n        if: '" + strings.ReplaceAll(condition, "'", "\"") + "'\n")
		var wf *WorkflowError
		if !errors.As(err, &wf) {
			t.Errorf("if: %q 应当报 WorkflowError，得到 %T（%v）", condition, err, err)
			continue
		}
		if !strings.Contains(wf.Msg, "不能直接引用 secrets") {
			t.Errorf("if: %q 的报错 %q 应含「不能直接引用 secrets」", condition, wf.Msg)
		}
		// 步骤在报错位置里从 1 数
		if !strings.Contains(wf.Msg, "jobs.build.steps[2].if") {
			t.Errorf("if: %q 的报错 %q 应含 jobs.build.steps[2].if", condition, wf.Msg)
		}
	}
}

func TestStepIfMayUseAnEnvVariableThatHoldsASecret(t *testing.T) {
	// GitHub 给出的办法：先把密钥赋给作业的 env，再在 if 里引用那个环境变量
	compiled := one(t, `  build:
    runs-on: ubuntu-latest
    env:
      TOKEN: ${{ secrets.deploy_token }}
    steps:
      - run: deploy
        if: ${{ env.TOKEN != '' }}
      - run: always
        if: always()
      - run: plain
        if: true
`)
	wantNames(t, "referenced_secret_names", ReferencedSecretNames(compiled.Jobs[0]), []string{"deploy_token"})
}

func TestJobIfSeesNoSecretsContext(t *testing.T) {
	_, err := tryOne(`  build:
    if: ${{ secrets.A != '' }}
    runs-on: ubuntu-latest
    steps:
      - run: echo one
`)
	var wf *WorkflowError
	if !errors.As(err, &wf) {
		t.Fatalf("作业级 if 引用 secrets 应当报 WorkflowError，得到 %T（%v）", err, err)
	}
	if !strings.Contains(wf.Msg, "secrets") {
		t.Errorf("报错 %q 应提到 secrets", wf.Msg)
	}
}
