package runs

// 作业容器 / 服务容器 / 环境。

import (
	"fmt"
	"math/big"
	"strings"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 能写的键（GitHub「Workflow syntax」）。服务容器比作业容器多 command / entrypoint。
// environment.deployment 只关系 GitHub 的部署记录（false = 用环境的密钥与变量、不建部署记录）：
// 我们没有部署记录，认下写法即可，不下发给 Runner
var (
	containerKeys    = keySet("image", "credentials", "env", "ports", "volumes", "options")
	serviceKeys      = keySet("image", "credentials", "env", "ports", "volumes", "options", "command", "entrypoint")
	environmentKeys  = keySet("name", "url", "deployment")
	credentialFields = []string{"username", "password"}
)

// containerOf：jobs.<id>.container → 规范化对象；没写就是 nil。
//
// 只写一个字符串就是镜像名（GitHub：只给镜像时可以省掉 image 这个键）。镜像名可以是表达式，
// 求出来是什么由 Runner 判；这里只认写法。
func containerOf(value any, at string) (*Dict, error) {
	if value == nil {
		return nil, nil
	}
	if text, ok := value.(string); ok {
		value = newDict("image", text)
	}
	d, ok := value.(*Dict)
	if !ok {
		return nil, wfErr("%s 必须是镜像名或对象", at)
	}
	if !dHas(d, "image") {
		return nil, wfErr("%s 要写镜像名（image）", at)
	}
	return containerObject(d, at, containerKeys, true)
}

// servicesOf：jobs.<id>.services：服务名 → 规范化对象；没写就是空。
func servicesOf(value any, at string) (*Dict, error) {
	out := NewDict()
	if value == nil {
		return out, nil
	}
	d, ok := value.(*Dict)
	if !ok {
		return nil, wfErr("%s 必须是映射（服务名 → 镜像等设置）", at)
	}
	for i, key := range d.keys {
		raw := d.vals[i]
		// 服务名同时是同一网络上的主机名（步骤里按名字访问服务）
		name, isText := key.(string)
		if !isText || py.Strip(name) == "" {
			return nil, wfErr("%s 的服务名必须是非空字符串", at)
		}
		rd, isDict := raw.(*Dict)
		if !isDict || !dHas(rd, "image") {
			return nil, wfErr("%s.%s 必须是带 image 的对象", at, name)
		}
		object, err := containerObject(rd, at+"."+name, serviceKeys, false)
		if err != nil {
			return nil, err
		}
		_ = out.Set(key, object)
	}
	return out, nil
}

// containerObject：容器对象的各键写法校验（作业容器与服务容器同一套规则，服务容器多两个键）。
//
// requiredImage：作业容器的镜像名不能为空；服务容器的 image 可以留空——GitHub：留空 = 不启动这个服务（按条件
// 启用服务就这么写，镜像名常是一个求出来可能为空的表达式）。
func containerObject(raw *Dict, at string, keys map[string]bool, requiredImage bool) (*Dict, error) {
	unknown := unknownKeys(raw, keys)
	if len(unknown) > 0 {
		joined, err := joinSortedText(unknown)
		if err != nil {
			return nil, err
		}
		return nil, wfErr("%s 不认识的键：%s", at, joined)
	}
	image, ok := dGet(raw, "image").(string)
	if !ok {
		return nil, wfErr("%s.image 必须是字符串", at)
	}
	if requiredImage && py.Strip(image) == "" {
		return nil, wfErr("%s.image 不能为空", at)
	}
	out := newDict("image", image)
	credentials := dGet(raw, "credentials")
	if credentials != nil {
		cd, isDict := credentials.(*Dict)
		if !isDict || len(unknownKeys(cd, keySet("username", "password"))) > 0 {
			return nil, wfErr("%s.credentials 只支持 username / password", at)
		}
		stored := NewDict()
		for _, k := range credentialFields {
			if dGet(cd, k) != nil {
				text, err := textOf(dGet(cd, k), at+".credentials."+k)
				if err != nil {
					return nil, err
				}
				_ = stored.Set(k, text)
			}
		}
		_ = out.Set("credentials", stored)
	}
	if pyTruth(dGet(raw, "env")) {
		env, err := envMap(dGet(raw, "env"), at+".env")
		if err != nil {
			return nil, err
		}
		_ = out.Set("env", env)
	}
	ports := dGet(raw, "ports")
	if ports != nil {
		items, isList := ports.(*List)
		if !isList || len(items.Items) == 0 {
			return nil, wfErr("%s.ports 必须是数组", at)
		}
		for i, port := range items.Items {
			// 端口号（80）；服务容器还可以写「主机端口:容器端口」「6379/tcp」。原样下发
			number, isInt := port.(*big.Int)
			valid := isInt && number.Sign() > 0 && number.Cmp(big.NewInt(65536)) < 0
			if text, isText := port.(string); isText && py.Strip(text) != "" {
				valid = true
			}
			if !valid {
				return nil, wfErr("%s.ports[%d] 必须是端口号或「主机端口:容器端口」", at, i+1)
			}
		}
		_ = out.Set("ports", &List{Items: append([]any(nil), items.Items...)})
	}
	volumes := dGet(raw, "volumes")
	if volumes != nil {
		list, isList := volumes.(*List)
		if !isList {
			return nil, wfErr("%s.volumes 必须是数组", at)
		}
		stored := make([]any, 0, len(list.Items))
		for i, v := range list.Items {
			text, err := textOf(v, fmt.Sprintf("%s.volumes[%d]", at, i+1))
			if err != nil {
				return nil, err
			}
			stored = append(stored, text)
		}
		_ = out.Set("volumes", &List{Items: stored})
	}
	options := dGet(raw, "options")
	if options != nil {
		text, isText := options.(string)
		if !isText {
			return nil, wfErr("%s.options 必须是字符串", at)
		}
		_ = out.Set("options", text)
	}
	for _, key := range []string{"command", "entrypoint"} {
		if dHas(raw, key) {
			list, err := stringListOf(dGet(raw, key), at+"."+key)
			if err != nil {
				return nil, err
			}
			_ = out.Set(key, list)
		}
	}
	return out, nil
}

// stringListOf：服务容器的 command / entrypoint：一个字符串，或字符串数组。
func stringListOf(value any, at string) (*List, error) {
	if text, ok := value.(string); ok {
		return &List{Items: []any{text}}, nil
	}
	list, ok := value.(*List)
	if !ok {
		return nil, wfErr("%s 必须是字符串或字符串数组", at)
	}
	out := make([]any, 0, len(list.Items))
	for i, v := range list.Items {
		text, err := textOf(v, fmt.Sprintf("%s[%d]", at, i+1))
		if err != nil {
			return nil, err
		}
		out = append(out, text)
	}
	return &List{Items: out}, nil
}

// environmentOf：jobs.<id>.environment → {name[, url][, deployment]}；没写就是 nil。
//
// 只写一个字符串就是环境名。名字与 url 都可以是表达式，求出来是什么由 Runner 判。
func environmentOf(value any, at string) (*Dict, error) {
	if value == nil {
		return nil, nil
	}
	if text, ok := value.(string); ok {
		value = newDict("name", text)
	}
	d, ok := value.(*Dict)
	if !ok {
		return nil, wfErr("%s 必须是环境名或带 name 的对象", at)
	}
	if unknown := unknownKeys(d, environmentKeys); len(unknown) > 0 {
		joined, err := joinSortedText(unknown)
		if err != nil {
			return nil, err
		}
		return nil, wfErr("%s 不认识的键：%s", at, joined)
	}
	if !dHas(d, "name") {
		return nil, wfErr("%s 要写环境名（name）", at)
	}
	name, err := textOf(dGet(d, "name"), at+".name")
	if err != nil {
		return nil, err
	}
	out := newDict("name", name)
	if dGet(d, "url") != nil {
		url, err := textOf(dGet(d, "url"), at+".url")
		if err != nil {
			return nil, err
		}
		_ = out.Set("url", url)
	}
	if dGet(d, "deployment") != nil {
		deployment, err := boolOf(dGet(d, "deployment"), at+".deployment")
		if err != nil {
			return nil, err
		}
		_ = out.Set("deployment", deployment)
	}
	return out, nil
}

// joinSortedText：各项排序后用「、」连起来——有不是字符串的项时报错。
func joinSortedText(items []any) (string, error) {
	sorted, err := pySorted(items)
	if err != nil {
		return "", err
	}
	parts := make([]string, len(sorted))
	for i, item := range sorted {
		s, ok := item.(string)
		if !ok {
			return "", typeErr("sequence item %d: expected str instance, %s found", i, pyTypeName(item))
		}
		parts[i] = s
	}
	return strings.Join(parts, "、"), nil
}
