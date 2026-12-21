package runs

// 作业容器 / 服务容器 / 环境的编译与任务载荷（原实现的单元测试的
// 「编译：作业容器 / 服务容器 / 环境」一节）。写法按 GitHub「Workflow syntax」认；值（含表达式）原样下发。

import (
	"math/big"
	"slices"
	"testing"
)

// jobWith：Python 的 job_with——runs-on: linux 的作业，extra 插在 steps 前面。
func jobWith(t *testing.T, extra string) *Job {
	t.Helper()
	return one(t, "  build:\n    runs-on: linux\n"+extra+"    steps: [{run: x}]\n").Jobs[0]
}

// cv：比较用的规范化文本（对象的键按文字排序，与写出来的先后无关）。
func cv(v any) string { return canonJSON(v) }

func TestJobContainerImageOnlyAndFullObject(t *testing.T) {
	// 只写镜像名 = {image}
	if got := cv(jobWith(t, "    container: node:18\n").Container); got != cv(newDict("image", "node:18")) {
		t.Errorf("只写镜像名应为 {image}，得到 %s", got)
	}
	job := jobWith(t,
		"    container:\n"+
			"      image: ghcr.io/owner/image\n"+
			"      credentials:\n"+
			"        username: ${{ github.actor }}\n"+
			"        password: ${{ secrets.REGISTRY_TOKEN }}\n"+
			"      env: {NODE_ENV: development, N: 3}\n"+
			"      ports: [80, 443]\n"+
			"      volumes: ['my_docker_volume:/volume_mount', /data/my_data]\n"+
			"      options: --cpus 1\n")
	want := newDict(
		"image", "ghcr.io/owner/image",
		"credentials", newDict("username", "${{ github.actor }}", "password", "${{ secrets.REGISTRY_TOKEN }}"),
		"env", newDict("NODE_ENV", "development", "N", "3"),
		"ports", &List{Items: []any{big.NewInt(80), big.NewInt(443)}},
		"volumes", &List{Items: []any{"my_docker_volume:/volume_mount", "/data/my_data"}},
		"options", "--cpus 1",
	)
	if got := cv(job.Container); got != cv(want) {
		t.Errorf("作业容器不对：\n得到 %s\n应为 %s", got, cv(want))
	}
	// 没写的键不占位；没写容器的作业是 None
	want = newDict("image", "node:18", "credentials", newDict("username", "u"))
	if got := cv(jobWith(t, "    container:\n      image: node:18\n      credentials: {username: u}\n").Container); got != cv(want) {
		t.Errorf("没写的键不该占位：得到 %s", got)
	}
	if jobWith(t, "").Container != nil {
		t.Errorf("没写容器的作业应为 nil，得到 %s", cv(jobWith(t, "").Container))
	}
}

func TestJobServices(t *testing.T) {
	job := jobWith(t,
		"    services:\n"+
			"      nginx:\n"+
			"        image: nginx\n"+
			"        ports: ['8080:80']\n"+
			"      redis:\n"+
			"        image: redis\n"+
			"        # 只给容器端口：主机端口由 Docker 随机分配\n"+
			"        ports: [6379/tcp]\n"+
			"      mysql:\n"+
			"        image: mysql:8\n"+
			"        command: --sql_mode=STRICT_TRANS_TABLES\n"+
			"        entrypoint: etcd\n"+
			"      extra:\n"+
			"        image: ${{ inputs.extra == true && 'busybox' || '' }}\n")
	want := newDict(
		"nginx", newDict("image", "nginx", "ports", &List{Items: []any{"8080:80"}}),
		"redis", newDict("image", "redis", "ports", &List{Items: []any{"6379/tcp"}}),
		// 镜像名可以留空（GitHub：留空 = 不启动这个服务）
		"extra", newDict("image", "${{ inputs.extra == true && 'busybox' || '' }}"),
		"mysql", newDict("image", "mysql:8",
			"command", &List{Items: []any{"--sql_mode=STRICT_TRANS_TABLES"}},
			"entrypoint", &List{Items: []any{"etcd"}}),
	)
	if got := cv(job.Services); got != cv(want) {
		t.Errorf("服务容器不对：\n得到 %s\n应为 %s", got, cv(want))
	}
	if got := jobWith(t, "    services: {}\n").Services; got == nil || got.Len() != 0 {
		t.Errorf("services: {} 应是空的，得到 %s", cv(got))
	}
	if got := jobWith(t, "").Services; got == nil || got.Len() != 0 {
		t.Errorf("没写 services 应是空的，得到 %s", cv(got))
	}
}

func TestJobEnvironmentForms(t *testing.T) {
	if got := cv(jobWith(t, "    environment: staging\n").Environment); got != cv(newDict("name", "staging")) {
		t.Errorf("只写名字应是 {name}，得到 %s", got)
	}
	want := newDict("name", "production", "url", "https://example.com")
	if got := cv(jobWith(t, "    environment:\n      name: production\n      url: https://example.com\n").Environment); got != cv(want) {
		t.Errorf("名字 + 地址：得到 %s", got)
	}
	// 名字与地址都可以是表达式；deployment 是布尔开关（只关系 GitHub 的部署记录）
	want = newDict("name", "${{ github.ref_name }}", "url", "${{ steps.deploy.outputs.url }}", "deployment", false)
	if got := cv(jobWith(t,
		"    environment:\n"+
			"      name: ${{ github.ref_name }}\n"+
			"      url: ${{ steps.deploy.outputs.url }}\n"+
			"      deployment: false\n").Environment); got != cv(want) {
		t.Errorf("表达式与 deployment：得到 %s", got)
	}
	if jobWith(t, "").Environment != nil {
		t.Errorf("没写环境的作业应为 nil，得到 %s", cv(jobWith(t, "").Environment))
	}
}

// Python：test_container_values_follow_matrix_axes——容器 / 服务 / 环境里引用矩阵轴的值跟着每个组合走。
func TestContainerValuesFollowMatrixAxes(t *testing.T) {
	text := "on: push\njobs:\n  build:\n    runs-on: linux\n" +
		"    strategy:\n" +
		"      matrix:\n" +
		"        include:\n" +
		"          - {image: 'node:18', env: staging, svc: redis}\n" +
		"          - {image: 'node:20', env: production, svc: ''}\n" +
		"    container: ${{ matrix.image }}\n" +
		"    services:\n" +
		"      db:\n" +
		"        image: ${{ matrix.svc }}\n" +
		"    environment: ${{ matrix.env }}\n" +
		"    steps: [{run: x}]\n"
	first, second := compileText(t, text).Jobs[0], compileText(t, text).Jobs[1]
	triple := func(job *Job) string {
		return cv([]any{job.Container, dGet(job.Environment, "name"), dGet(dGet(job.Services, "db").(*Dict), "image")})
	}
	if got, want := triple(first), cv([]any{newDict("image", "node:18"), "staging", "redis"}); got != want {
		t.Errorf("第一个组合：得到 %s，应为 %s", got, want)
	}
	if got, want := triple(second), cv([]any{newDict("image", "node:20"), "production", ""}); got != want {
		t.Errorf("第二个组合：得到 %s，应为 %s", got, want)
	}
}

// Python：test_container_services_environment_write_errors
func TestContainerServicesEnvironmentWriteErrors(t *testing.T) {
	cases := []struct{ extra, why string }{
		{"    container: []\n", "jobs.build.container 必须是镜像名或对象"},
		{"    container: {image: node, network: host}\n", "jobs.build.container 不认识的键：network"},
		{"    container: {env: {A: b}}\n", "jobs.build.container 要写镜像名"},
		{"    container: ''\n", "jobs.build.container.image 不能为空"},
		{"    container: {image: 18}\n", "jobs.build.container.image 必须是字符串"},
		{"    container: {image: node, credentials: {user: u}}\n", "只支持 username / password"},
		{"    container: {image: node, credentials: {username: u, password: 1}}\n", "password 必须是非空字符串"},
		{"    container: {image: node, ports: []}\n", "ports 必须是数组"},
		{"    container: {image: node, ports: [true]}\n", "ports[1] 必须是端口号"},
		{"    container: {image: node, ports: [80, 0]}\n", "ports[2] 必须是端口号"},
		{"    container: {image: node, ports: [80, 70000]}\n", "ports[2] 必须是端口号"},
		{"    container: {image: node, ports: ['']}\n", "ports[1] 必须是端口号"},
		{"    container: {image: node, ports: 80}\n", "ports 必须是数组"},
		{"    container: {image: node, volumes: ['/a:/b', '']}\n", "volumes[2] 必须是非空字符串"},
		{"    container: {image: node, volumes: '/a:/b'}\n", "volumes 必须是数组"},
		{"    container: {image: node, options: ['--cpus', '1']}\n", "options 必须是字符串"},
		// command / entrypoint 只有服务容器能写
		{"    container: {image: node, command: x}\n", "jobs.build.container 不认识的键：command"},
		{"    services: [nginx]\n", "jobs.build.services 必须是映射"},
		{"    services: {nginx: nginx}\n", "jobs.build.services.nginx 必须是带 image 的对象"},
		{"    services: {nginx: {ports: [80]}}\n", "jobs.build.services.nginx 必须是带 image 的对象"},
		{"    services: {nginx: {image: nginx, entrypoint: x, network: host}}\n", "不认识的键：network"},
		{"    services: {nginx: {image: nginx, command: [a, 1]}}\n", "command[2] 必须是非空字符串"},
		{"    services: {nginx: {image: nginx, entrypoint: {a: b}}}\n", "entrypoint 必须是字符串或字符串数组"},
		{"    services: {8080: {image: nginx}}\n", "服务名必须是非空字符串"},
		{"    environment: []\n", "jobs.build.environment 必须是环境名或带 name 的对象"},
		{"    environment: {url: https://example.com}\n", "jobs.build.environment 要写环境名"},
		{"    environment: ''\n", "jobs.build.environment.name 必须是非空字符串"},
		{"    environment: {name: a, deployment: 'false'}\n", "deployment 必须是 true / false"},
		{"    environment: {name: a, protected: true}\n", "jobs.build.environment 不认识的键：protected"},
	}
	for _, c := range cases {
		_, err := tryOne("  build:\n    runs-on: linux\n" + c.extra + "    steps: [{run: x}]\n")
		wantWfErr(t, err, c.why)
	}
}

// Python：test_task_payload_carries_container_services_environment
func TestTaskPayloadCarriesContainerServicesEnvironment(t *testing.T) {
	job := jobWith(t,
		"    container: node:18\n"+
			"    services:\n"+
			"      redis:\n"+
			"        image: redis\n"+
			"        env:\n"+
			"          PASSWORD: ${{ secrets.REDIS_PASSWORD }}\n"+
			"    environment:\n"+
			"      name: production\n"+
			"      url: https://example.com\n"+
			"      deployment: false\n")
	payload, err := BuildTaskPayload(job, newDict("ref", "refs/heads/main"), NewDict(), nil)
	if err != nil {
		t.Fatalf("build_task_payload：%v", err)
	}
	jobPart := dGet(payload, "job").(*Dict)
	if got, want := cv(dGet(jobPart, "container")), cv(newDict("image", "node:18")); got != want {
		t.Errorf("载荷里的 container：得到 %s，应为 %s", got, want)
	}
	want := newDict("redis", newDict("image", "redis", "env", newDict("PASSWORD", "${{ secrets.REDIS_PASSWORD }}")))
	if got := cv(dGet(jobPart, "services")); got != cv(want) {
		t.Errorf("载荷里的 services：得到 %s，应为 %s", got, cv(want))
	}
	// deployment 只关系 GitHub 的部署记录，不下发
	if got, want := cv(dGet(jobPart, "environment")), cv(newDict("name", "production", "url", "https://example.com")); got != want {
		t.Errorf("载荷里的 environment：得到 %s，应为 %s", got, want)
	}
	// 改载荷里的对象不会连带改到作业本身
	dGet(jobPart, "container").(*Dict).Set("image", "changed")
	if got := cv(job.Container); got != cv(newDict("image", "node:18")) {
		t.Errorf("改载荷不该动作业本身：作业的容器成了 %s", got)
	}
}

// Python：test_task_payload_and_spec_omit_what_is_not_written
func TestTaskPayloadAndSpecOmitWhatIsNotWritten(t *testing.T) {
	job := jobWith(t, "")
	payload, err := BuildTaskPayload(job, NewDict(), NewDict(), nil)
	if err != nil {
		t.Fatalf("build_task_payload：%v", err)
	}
	for _, name := range []string{"container", "services", "environment"} {
		if dGet(payload, "job").(*Dict).Has(name) {
			t.Errorf("没写的 %s 不该出现在载荷里", name)
		}
		if job.ToDict().Has(name) {
			t.Errorf("没写的 %s 不该出现在作业规格里", name)
		}
	}
	// 这次改动之前存下的作业规格（没有这三项）读出来按没写处理
	clone, err := JobFromDict(newDict(
		"key", "build", "name", "build", "needs", &List{}, "capabilities", &List{Items: []any{"linux"}},
		"env", NewDict(), "defaults", NewDict(), "timeout_sec", big.NewInt(60), "continue_on_error", false,
		"steps", &List{Items: []any{newDict("run", "x")}}, "condition", nil, "outputs", NewDict(), "matrix", NewDict(),
	))
	if err != nil {
		t.Fatalf("Job.from_dict：%v", err)
	}
	if clone.Container != nil || clone.Services == nil || clone.Services.Len() != 0 || clone.Environment != nil {
		t.Errorf("旧规格读出来应为 (None, {}, None)，得到 (%s, %s, %s)", cv(clone.Container), cv(clone.Services), cv(clone.Environment))
	}
}

// Python：test_job_roundtrip_with_container_and_environment
func TestJobRoundtripWithContainerAndEnvironment(t *testing.T) {
	job := jobWith(t,
		"    container: {image: node, ports: [80]}\n"+
			"    services: {redis: {image: redis, command: x}}\n"+
			"    environment: {name: staging, deployment: true}\n")
	clone, err := JobFromDict(job.ToDict())
	if err != nil {
		t.Fatalf("Job.from_dict：%v", err)
	}
	if got, want := cv(clone.ToDict()), cv(job.ToDict()); got != want {
		t.Errorf("往返之后不一样：\n得到 %s\n应为 %s", got, want)
	}
}

// Python：test_secrets_in_container_credentials_and_env_are_collected
func TestSecretsInContainerCredentialsAndEnvAreCollected(t *testing.T) {
	job := jobWith(t,
		"    container:\n"+
			"      image: ghcr.io/owner/image\n"+
			"      credentials:\n"+
			"        username: ${{ github.actor }}\n"+
			"        password: ${{ secrets.REGISTRY_TOKEN }}\n"+
			"    services:\n"+
			"      redis:\n"+
			"        image: redis\n"+
			"        env:\n"+
			"          PASSWORD: ${{ secrets.REDIS_PASSWORD }}\n"+
			"      mysql:\n"+
			"        image: mysql\n"+
			"        credentials:\n"+
			"          password: ${{ secrets.registry_token }}\n")
	// 拉私有镜像的密码经容器的凭据与环境变量进入任务：这几处引用到的密钥要随任务下发
	if got := ReferencedSecretNames(job); !slices.Equal(got, []string{"REGISTRY_TOKEN", "REDIS_PASSWORD"}) {
		t.Errorf("引用到的密钥：得到 %v", got)
	}
	// 环境名与部署地址不能引用密钥（Runner 预检会拦），这里不扫
	if got := ReferencedSecretNames(jobWith(t, "    environment: {name: production, url: https://example.com}\n")); len(got) != 0 {
		t.Errorf("环境名与地址不该扫出密钥，得到 %v", got)
	}
}
