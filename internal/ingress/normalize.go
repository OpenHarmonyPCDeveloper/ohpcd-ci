package ingress

// AtomGit webhook → 控制面的归一化事件。
//
// 协议正本在 ohpcd-runner/protocol。
//
// `Raw` 给的是 **GitHub 形状**的事件载荷，不是 AtomGit 原始载荷：同一份 workflow 里的
// `github.event.pull_request.number` 在 GitHub 和 AtomGit 上取到的是同一个键。
//
// 载荷形状以 AtomGit 官方文档的示例为准（GitLab 风格：合并请求在 `object_attributes` 里）。
// 带「待实发核实」注释的地方，官方文档没写全，载荷形状还没有经实际请求核实过——用到之前先拿真实请求对一遍。

import (
	"regexp"
	"strings"
	"unicode"
)

const (
	EventPush             = "push"
	EventPullRequest      = "pull_request"
	EventWorkflowDispatch = "workflow_dispatch"
	EventRebuild          = "rebuild"
	EventSchedule         = "schedule" // 接入层自己的定时器合成的（见 schedule.go），托管平台不发这种事件
)

// 与现网旧网关 / 旧版 reporter 共用同一套评论 marker：这些评论回到 webhook 里不能再触发构建
var BotMarkers = []string{"<!-- CI-BOT:", "<!-- LVL:", "<!-- OHPCD-BOT:"}

// MaxChangedFiles：RunEventBody.changed_files 的上限
const MaxChangedFiles = 1000

var (
	shaRe     = regexp.MustCompile(`^[0-9a-fA-F]{7,64}$`)
	allZeroRe = regexp.MustCompile(`^0+$`)
)

// Ignored：这个投递不该建 run（原因进账本）。
type Ignored struct{ Reason string }

// Event：一个归一化事件。
type Event struct {
	Repo         string
	Name         string
	Body         map[string]any // 控制面 RunEventBody 的形状，原样送 POST /v1/runs
	PRNumber     *int64
	Action       *string
	DisplayTitle string
	Author       string // PR 作者（代码是谁写的）；actor 是谁触发了事件，两者可以不是同一个人
	Raw          map[string]any
}

func (e *Event) HeadSHA() string { return pyStr(or(e.Body["head_sha"], "")) }
func (e *Event) Actor() string   { return pyStr(or(e.Body["actor"], "")) }

// Classify：X-GitCode-Event → push / tag_push / merge_request / note / other。
// 值形如 `Push Hook` / `Tag Push Hook` / `Merge Request Hook` / `Note Hook`；旧网关也是按子串判的。
func Classify(eventHeader string) string {
	h := strings.ToLower(eventHeader)
	switch {
	case strings.Contains(h, "tag push") || strings.Contains(h, "tag_push"):
		return "tag_push"
	case strings.Contains(h, "push"):
		return "push"
	case strings.Contains(h, "merge request") || strings.Contains(h, "merge_request"):
		return "merge_request"
	case strings.Contains(h, "note") || strings.Contains(h, "comment"):
		return "note"
	}
	return "other"
}

// RepoName：目标仓库 owner/name：push 在 `project`，合并请求在 `project` / `repository`（= 目标仓库）。
// 待实发核实：真实载荷里到底是 `path_with_namespace` 还是 `full_name`，两种都读。
func RepoName(payload map[string]any) string {
	candidates := []any{payload["project"], payload["repository"], obj(payload["object_attributes"])["target"]}
	for _, c := range candidates {
		if m, ok := c.(map[string]any); ok {
			// 两个键都没有 → 空串（pyStr(nil) 是 "None"，不能直接当名字用）
			if name := pyStr(or(or(m["path_with_namespace"], m["full_name"]), "")); name != "" {
				return strings.Trim(strings.TrimSpace(name), "/")
			}
		}
	}
	return ""
}

// ParseCommand：评论里的命令（"/rebuild" → "rebuild"，没有 → ""）。逐行扫，跳过 markdown 引用行
// （引用 bot 评论时原文里的 marker 会被拼进来）。
func ParseCommand(text string) string {
	for _, line := range splitLines(text) {
		s := strings.TrimLeftFunc(line, unicode.IsSpace)
		if s == "" || strings.HasPrefix(s, ">") {
			continue
		}
		for _, cmd := range []string{"/rebuild"} {
			if strings.HasPrefix(s, cmd) {
				return cmd[1:]
			}
		}
	}
	return ""
}

func username(user any) string {
	if m, ok := user.(map[string]any); ok {
		return pyStr(or(or(m["username"], m["login"]), ""))
	}
	return ""
}

func user(login string) any {
	if login == "" {
		return nil
	}
	return map[string]any{"login": login}
}

// commitFiles：push 载荷里各提交的文件并集；载荷没带文件表 → nil（未知，控制面对 paths 过滤放行）。
func commitFiles(commits any) []string {
	var out []string
	seenKeys := false
	for _, c := range list(commits) {
		m, ok := c.(map[string]any)
		if !ok {
			continue
		}
		for _, key := range []string{"added", "modified", "removed"} {
			files, ok := m[key].([]any)
			if !ok {
				continue
			}
			seenKeys = true
			for _, f := range files {
				if s, ok := f.(string); ok {
					dup := false
					for _, x := range out {
						if x == s {
							dup = true
							break
						}
					}
					if !dup {
						out = append(out, s)
					}
				}
			}
		}
	}
	if !seenKeys {
		return nil
	}
	if len(out) > MaxChangedFiles {
		out = out[:MaxChangedFiles]
	}
	return out
}

func normalizePush(payload map[string]any, deliveryID string) (*Event, *Ignored, error) {
	ref := pyStr(or(payload["ref"], ""))
	sha := pyStr(or(or(payload["after"], payload["checkout_sha"]), ""))
	if ref == "" || sha == "" {
		return nil, &Ignored{"missing_ref_or_sha"}, nil
	}
	if allZeroRe.MatchString(sha) {
		return nil, &Ignored{"ref_deleted"}, nil // 删分支 / 删标签
	}
	repo := RepoName(payload)
	if repo == "" {
		return nil, &Ignored{"missing_repository"}, nil
	}
	actor := pyStr(or(payload["user_username"], username(payload["user"])))
	var commits []map[string]any
	for _, c := range list(payload["commits"]) {
		if m, ok := c.(map[string]any); ok {
			commits = append(commits, m)
		}
	}
	var firstLine []string
	if len(commits) > 0 {
		firstLine = splitLines(pyStr(or(commits[0]["message"], "")))
	}
	title := strings.TrimSpace(pyStr(or(payload["message"], "")))
	if title == "" && len(firstLine) > 0 {
		title = strings.TrimSpace(firstLine[0])
	}
	var actorAny any
	if actor != "" {
		actorAny = actor
	}
	var headCommit any
	commitList := make([]any, 0, len(commits))
	for _, c := range commits {
		commitList = append(commitList, map[string]any{
			"id":       c["id"],
			"message":  c["message"],
			"added":    or(c["added"], []any{}),
			"modified": or(c["modified"], []any{}),
			"removed":  or(c["removed"], []any{}),
		})
		if len(commitList) == 1 {
			headCommit = map[string]any{"id": c["id"], "message": c["message"]}
		}
	}
	body := map[string]any{
		"delivery_id": deliveryID,
		"name":        EventPush,
		"ref":         ref,
		"head_sha":    sha,
		"actor":       actorAny,
		// push 本身就要求写权限（GitHub 对 push 事件不设放行）
		"write_access":  true,
		"display_title": trunc(title, 500),
		"raw": map[string]any{
			"ref":         ref,
			"before":      payload["before"],
			"after":       sha,
			"pusher":      user(actor),
			"repository":  map[string]any{"full_name": repo},
			"commits":     commitList,
			"head_commit": headCommit,
		},
	}
	if files := commitFiles(payload["commits"]); files != nil {
		body["changed_files"] = files
	}
	return &Event{Repo: repo, Name: EventPush, Body: body, DisplayTitle: trunc(title, 500)}, nil, nil
}

func normalizeMergeRequest(payload map[string]any, deliveryID string, lastHeadSHA *string) (*Event, *Ignored, error) {
	oa, ok := payload["object_attributes"].(map[string]any)
	if !ok {
		return nil, &Ignored{"missing_object_attributes"}, nil
	}
	rawAction := strings.ToLower(strings.TrimSpace(pyStr(or(oa["action"], ""))))
	number := or(oa["iid"], oa["number"])
	if !truthy(number) {
		return nil, &Ignored{"missing_iid"}, nil
	}
	headSHA := pyStr(or(or(obj(oa["last_commit"])["id"], oa["last_commit_id"]), ""))
	if headSHA == "" {
		return nil, &Ignored{"missing_head_sha"}, nil
	}
	repo := RepoName(payload)
	if repo == "" {
		return nil, &Ignored{"missing_repository"}, nil
	}

	// AtomGit 的 action：open / update / merge / close（旧网关生产里还见过 reopen）
	var action string
	switch rawAction {
	case "open", "opened":
		action = "opened"
	case "reopen", "reopened":
		action = "reopened"
	case "merge", "merged", "close", "closed":
		action = "closed"
	case "update", "updated":
		// update 在推新提交和改标题 / 打标签时都会发：头 SHA 变了才是 synchronize。
		// 没见过这个 PR（进程刚启动）→ 按 synchronize 算：多跑一次好过漏掉新提交
		if lastHeadSHA == nil || *lastHeadSHA != headSHA {
			action = "synchronize"
		} else {
			action = "edited"
		}
	default:
		shown := rawAction
		if shown == "" {
			shown = "empty"
		}
		return nil, &Ignored{"unsupported_action:" + shown}, nil
	}

	source := obj(oa["source"])
	sourceName := strings.Trim(pyStr(or(or(source["path_with_namespace"], source["full_name"]), "")), "/")
	srcID, tgtID := oa["source_project_id"], oa["target_project_id"]
	fork := (srcID != nil && tgtID != nil && !pyEq(srcID, tgtID)) || (sourceName != "" && sourceName != repo)
	author := username(oa["author"])
	sender := username(payload["user"])
	if sender == "" {
		sender = author
	}
	sourceBranch := pyStr(or(oa["source_branch"], ""))
	targetBranch := pyStr(or(oa["target_branch"], ""))
	targetSHA := pyStr(or(obj(oa["target_branch_commit"])["id"], ""))
	merged := rawAction == "merge" || rawAction == "merged" || oa["state"] == "merged"
	title := pyStr(or(oa["title"], ""))
	n, err := pyInt(number)
	if err != nil {
		return nil, nil, err
	}
	state := "open"
	if action == "closed" {
		state = "closed"
	}
	var senderAny any
	if sender != "" {
		senderAny = sender
	}
	raw := map[string]any{
		"action": action,
		"number": n,
		"pull_request": map[string]any{
			"number": n,
			"title":  title,
			"body":   oa["description"],
			"state":  state,
			"merged": merged,
			"user":   user(author),
			"head": map[string]any{
				"sha":  headSHA,
				"ref":  sourceBranch,
				"repo": map[string]any{"full_name": or(sourceName, repo)},
			},
			"base":     map[string]any{"sha": targetSHA, "ref": targetBranch, "repo": map[string]any{"full_name": repo}},
			"html_url": oa["url"],
		},
		"repository": map[string]any{"full_name": repo},
		"sender":     user(sender),
	}
	body := map[string]any{
		"delivery_id": deliveryID,
		"name":        EventPullRequest,
		"action":      action,
		"head_sha":    headSHA,
		"head_ref":    sourceBranch,
		"base_ref":    targetBranch,
		"pull_number": n,
		"actor":       senderAny,
		"fork":        fork,
		// 首次贡献者要查提交历史，接入层不判；fork 与写权限两条已足够触发放行
		"first_contribution": false,
		// 写权限由引擎查托管平台后回填；查不到就保持 None（控制面：未知 = PR 要放行）
		"write_access":  nil,
		"display_title": trunc(title, 500),
		"raw":           raw,
	}
	return &Event{
		Repo: repo, Name: EventPullRequest, Body: body,
		PRNumber: &n, Action: &action, DisplayTitle: trunc(title, 500), Author: author, Raw: raw,
	}, nil, nil
}

func normalizeNote(payload map[string]any, deliveryID string) (*Event, *Ignored, error) {
	oa, ok := payload["object_attributes"].(map[string]any)
	if !ok {
		return nil, &Ignored{"missing_object_attributes"}, nil
	}
	if b, ok := oa["system"].(bool); ok && b {
		return nil, &Ignored{"system_note"}, nil
	}
	pr := obj(payload["merge_request"])
	kind := strings.ToLower(pyStr(or(oa["noteable_type"], "")))
	if !strings.Contains(kind, "merge") && len(pr) == 0 {
		return nil, &Ignored{"not_pull_request_comment"}, nil
	}
	note := pyStr(or(oa["note"], ""))
	command := ParseCommand(note)
	if command == "" {
		if ContainsAny(note, BotMarkers) {
			return nil, &Ignored{"bot_comment"}, nil
		}
		return nil, &Ignored{"no_command"}, nil
	}
	number := or(or(pr["iid"], pr["number"]), or(oa["iid"], oa["target_iid"]))
	if !truthy(number) {
		return nil, &Ignored{"missing_iid"}, nil
	}
	repo := RepoName(payload)
	if repo == "" {
		return nil, &Ignored{"missing_repository"}, nil
	}
	n, err := pyInt(number)
	if err != nil {
		return nil, nil, err
	}
	actor := username(payload["user"])
	if actor == "" {
		actor = username(oa["operator_user"])
	}
	var actorAny any
	if actor != "" {
		actorAny = actor
	}
	body := map[string]any{"delivery_id": deliveryID, "name": EventWorkflowDispatch, "actor": actorAny}
	return &Event{
		Repo: repo, Name: EventRebuild, Body: body, PRNumber: &n, Action: &command,
		DisplayTitle: pyStr(or(pr["title"], "")),
	}, nil, nil
}

// Normalize：一个投递 → 归一化事件；不该建 run 的给 Ignored。纯函数，不做 IO。
// 载荷形状不对（比如 iid 不是数字）返回 error——这不是「等一等再试」能好的。
func Normalize(eventHeader, deliveryID string, payload any, lastHeadSHA *string) (*Event, *Ignored, error) {
	m, ok := payload.(map[string]any)
	if !ok {
		return nil, &Ignored{"payload_not_object"}, nil
	}
	switch kind := Classify(eventHeader); kind {
	case "push", "tag_push":
		return normalizePush(m, deliveryID)
	case "merge_request":
		return normalizeMergeRequest(m, deliveryID, lastHeadSHA)
	case "note":
		return normalizeNote(m, deliveryID)
	default:
		header := eventHeader
		if header == "" {
			header = "empty"
		}
		return nil, &Ignored{"unsupported_event:" + header}, nil
	}
}

// DispatchEvent：接入层自己合成的 workflow_dispatch 事件（手动触发 / 定时触发）——托管平台不会发这种事件。
// inputs 是调用方给的输入（按请求里的键序，值是字符串或 nil）；没给 = 空表（不是 None）。
func DispatchEvent(deliveryID, repo, ref, headSHA, actor string, inputs *od, title string) *Event {
	fullRef := ref // 已经是完整 ref，或者直接给的是提交 SHA
	if !strings.HasPrefix(ref, "refs/") && !shaRe.MatchString(ref) {
		fullRef = "refs/heads/" + ref
	}
	in := inputs
	if in == nil || len(in.Keys) == 0 {
		in = newOD()
	}
	var actorAny any
	if actor != "" {
		actorAny = actor
	}
	raw := map[string]any{
		"action":     nil,
		"inputs":     in,
		"ref":        fullRef,
		"repository": map[string]any{"full_name": repo},
		"sender":     user(actor),
	}
	body := map[string]any{
		"delivery_id":   deliveryID,
		"name":          EventWorkflowDispatch,
		"ref":           fullRef,
		"head_sha":      headSHA,
		"actor":         actorAny,
		"write_access":  true, // 能调触发接口的就是平台管理员 / 服务令牌持有者
		"inputs":        in,
		"display_title": trunc(title, 500),
		"raw":           raw,
	}
	return &Event{Repo: repo, Name: EventWorkflowDispatch, Body: body, DisplayTitle: trunc(title, 500), Raw: raw}
}

// ScheduleEvent：接入层自己合成的 schedule 事件（cron 到点没有 webhook 可收，定时器就在接入层，见 schedule.go）。
// 工作流里 github.event.schedule 取到的是触发的 cron 原文。没有触发人：GitHub 上这类构建显示的是系统账号，
// 这里 actor 留空（控制面建 run 时创建人为空）。
func ScheduleEvent(deliveryID, repo, ref, headSHA, cron, title string) *Event {
	raw := map[string]any{
		"schedule":   cron,
		"ref":        ref,
		"repository": map[string]any{"full_name": repo},
	}
	body := map[string]any{
		"delivery_id":   deliveryID,
		"name":          EventSchedule,
		"ref":           ref,
		"head_sha":      headSHA,
		"actor":         nil,
		"write_access":  true, // 默认分支上的代码，没有「要不要放行」的问题
		"display_title": trunc(title, 500),
		"raw":           raw,
	}
	return &Event{Repo: repo, Name: EventSchedule, Body: body, DisplayTitle: trunc(title, 500), Raw: raw}
}

// LooksLikeSHA：7–64 位十六进制。
func LooksLikeSHA(value string) bool { return shaRe.MatchString(value) }

func ContainsAny(s string, subs []string) bool {
	for _, x := range subs {
		if strings.Contains(s, x) {
			return true
		}
	}
	return false
}
