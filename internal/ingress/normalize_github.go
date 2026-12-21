package ingress

// GitHub webhook → 控制面的归一化事件。产出与 normalize.go（AtomGit）相同形状的 Event / Body：
// 控制面那边的事件体只有一个形状（RunEventBody），工作流里的 `github.event` 也取同一套键，
// 所以两个平台在归一化之后没有差别——建 run、回写、账本都不必再分平台。
//
// 载荷形状以 GitHub 官方文档「Webhook events and payloads」为准；合并请求对象
// 里面的字段名取自 REST 文档「Pull requests」的应答结构。标「待核实」的地方是文档没有
// 逐个列出的字段。
//
// 与 AtomGit 的三处不同：
//   - 事件名在 X-GitHub-Event 里，是 push / pull_request / issue_comment 这样的固定值（不是子串匹配）；
//   - 合并请求在顶层的 pull_request 里（不在 object_attributes 里），动作名直接给（opened / synchronize / …）；
//   - 评论事件里，「这条议题是不是合并请求」看 issue.pull_request 在不在。

import "strings"

// 接入层认的两个托管平台（投递地址里 /webhook/ 后面那一段，也是账本里的 provider）。
const (
	SourceAtomGit = "atomgit"
	SourceGitHub  = "github"
)

// providerOf：一个仓库 / 一条投递所在的托管平台。空 = atomgit（账本里不带平台的行按 AtomGit 算）。
func providerOf(provider string) string {
	if provider = strings.ToLower(strings.TrimSpace(provider)); provider != "" {
		return provider
	}
	return SourceAtomGit
}

// GitHub 的请求头。
const (
	GitHubEventHeader    = "X-GitHub-Event"
	GitHubDeliveryHeader = "X-GitHub-Delivery"
	HubSignatureHeader   = "X-Hub-Signature-256"
)

// NormalizeGitHub：GitHub 的一条投递 → 归一化事件；不该建 run 的给 Ignored。纯函数，不做 IO。
// eventHeader 是 X-GitHub-Event 的原值。载荷形状不对返回 error（同 Normalize）。
func NormalizeGitHub(eventHeader, deliveryID string, payload any, _ *string) (*Event, *Ignored, error) {
	m, ok := payload.(map[string]any)
	if !ok {
		return nil, &Ignored{"payload_not_object"}, nil
	}
	switch strings.ToLower(strings.TrimSpace(eventHeader)) {
	case "push":
		return normalizeGitHubPush(m, deliveryID)
	case "pull_request":
		return normalizeGitHubPullRequest(m, deliveryID)
	case "issue_comment":
		return normalizeGitHubComment(m, deliveryID)
	default:
		header := eventHeader
		if header == "" {
			header = "empty"
		}
		return nil, &Ignored{"unsupported_event:" + header}, nil
	}
}

// ghLogin：GitHub 的用户对象取用户名（login）。
func ghLogin(v any) string {
	if m, ok := v.(map[string]any); ok {
		return pyStr(or(m["login"], ""))
	}
	return ""
}

// ghRepoName：载荷里的目标仓库 repository.full_name（原样，不转大小写——控制面按不分大小写找）。
func ghRepoName(payload map[string]any) string {
	return strings.Trim(strings.TrimSpace(pyStr(or(obj(payload["repository"])["full_name"], ""))), "/")
}

// repoNameOf：这份投递属于哪个仓库——按来源取，归一化和「按密钥的投递地址上比对密钥所属的仓库」
// 都只走这一个函数。两处读的字段必须相同：GitHub 的载荷只认 repository.full_name，AtomGit 的按
// RepoName 的顺序找（project / repository / object_attributes.target）。要是这里读 project、归一化读
// repository，一份载荷里把两个仓库分别写进这两个字段，拿 A 仓库的密钥就能给 B 仓库塞投递。
func repoNameOf(source string, payload map[string]any) string {
	if strings.EqualFold(strings.TrimSpace(source), SourceGitHub) {
		return ghRepoName(payload)
	}
	return RepoName(payload)
}

// githubPushTitle：推送的标题 = 头提交（head_commit）说明的第一行。GitHub 的 commits 按时间顺序排
// （最早的在前），与 AtomGit 相反，所以这里不看 commits[0]。
func githubPushTitle(payload map[string]any) string {
	if lines := splitLines(pyStr(or(obj(payload["head_commit"])["message"], ""))); len(lines) > 0 {
		return strings.TrimSpace(lines[0])
	}
	return ""
}

func normalizeGitHubPush(payload map[string]any, deliveryID string) (*Event, *Ignored, error) {
	ref := pyStr(or(payload["ref"], ""))
	sha := pyStr(or(payload["after"], ""))
	if ref == "" || sha == "" {
		return nil, &Ignored{"missing_ref_or_sha"}, nil
	}
	if allZeroRe.MatchString(sha) {
		return nil, &Ignored{"ref_deleted"}, nil // 删分支 / 删标签（after 是一串 0）
	}
	repo := ghRepoName(payload)
	if repo == "" {
		return nil, &Ignored{"missing_repository"}, nil
	}
	// 待核实：pusher 对象里有没有 login——旧一些的载荷只有 name / email，所以退到 name，再退到 sender
	actor := ghLogin(payload["pusher"])
	if actor == "" {
		actor = pyStr(or(obj(payload["pusher"])["name"], ""))
	}
	if actor == "" {
		actor = ghLogin(payload["sender"])
	}
	title := githubPushTitle(payload)
	var actorAny any
	if actor != "" {
		actorAny = actor
	}
	commitList := []any{}
	for _, c := range list(payload["commits"]) {
		if m, ok := c.(map[string]any); ok {
			commitList = append(commitList, map[string]any{"id": or(m["id"], m["sha"]), "message": m["message"]})
		}
	}
	// GitHub 的推送载荷里各提交不带文件表 → changed_files 不给（控制面对 paths 过滤放行）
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
			"head_commit": payload["head_commit"],
		},
	}
	return &Event{Repo: repo, Name: EventPush, Body: body, DisplayTitle: trunc(title, 500)}, nil, nil
}

func normalizeGitHubPullRequest(payload map[string]any, deliveryID string) (*Event, *Ignored, error) {
	pr, ok := payload["pull_request"].(map[string]any)
	if !ok {
		return nil, &Ignored{"missing_pull_request"}, nil
	}
	action := strings.ToLower(strings.TrimSpace(pyStr(or(payload["action"], ""))))
	if action == "" {
		return nil, &Ignored{"missing_action"}, nil
	}
	number := or(or(payload["number"], pr["number"]), "")
	if !truthy(number) {
		return nil, &Ignored{"missing_iid"}, nil
	}
	head := obj(pr["head"])
	headSHA := pyStr(or(head["sha"], ""))
	if headSHA == "" {
		return nil, &Ignored{"missing_head_sha"}, nil
	}
	repo := ghRepoName(payload)
	if repo == "" {
		return nil, &Ignored{"missing_repository"}, nil
	}
	// 动作名原样交上去（opened / synchronize / reopened / closed / edited / labeled …）：
	// 这个工作流关心哪些动作由控制面按 on.pull_request.types 判断，接入层不替它筛。
	n, err := pyInt(number)
	if err != nil {
		return nil, nil, err
	}
	base := obj(pr["base"])
	headRepo := strings.Trim(pyStr(or(obj(head["repo"])["full_name"], "")), "/")
	fork := headRepo != "" && !strings.EqualFold(headRepo, repo)
	author := ghLogin(pr["user"])
	sender := ghLogin(payload["sender"])
	if sender == "" {
		sender = author
	}
	sourceBranch := pyStr(or(head["ref"], ""))
	targetBranch := pyStr(or(base["ref"], ""))
	targetSHA := pyStr(or(base["sha"], ""))
	merged := pr["merged"] == true || truthy(pr["merged_at"])
	title := pyStr(or(pr["title"], ""))
	state := strings.ToLower(pyStr(or(pr["state"], "open")))
	if action == "closed" && state == "" {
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
			"number": n, "title": title, "body": pr["body"], "state": state, "merged": merged,
			"user":     user(author),
			"head":     map[string]any{"sha": headSHA, "ref": sourceBranch, "repo": map[string]any{"full_name": or(headRepo, repo)}},
			"base":     map[string]any{"sha": targetSHA, "ref": targetBranch, "repo": map[string]any{"full_name": repo}},
			"html_url": pr["html_url"],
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

func normalizeGitHubComment(payload map[string]any, deliveryID string) (*Event, *Ignored, error) {
	action := strings.ToLower(strings.TrimSpace(pyStr(or(payload["action"], ""))))
	if action == "deleted" {
		return nil, &Ignored{"comment_deleted"}, nil
	}
	issue := obj(payload["issue"])
	if issue["pull_request"] == nil {
		return nil, &Ignored{"not_pull_request_comment"}, nil
	}
	note := pyStr(or(obj(payload["comment"])["body"], ""))
	command := ParseCommand(note)
	if command == "" {
		if ContainsAny(note, BotMarkers) {
			return nil, &Ignored{"bot_comment"}, nil
		}
		return nil, &Ignored{"no_command"}, nil
	}
	number := issue["number"]
	if !truthy(number) {
		return nil, &Ignored{"missing_iid"}, nil
	}
	repo := ghRepoName(payload)
	if repo == "" {
		return nil, &Ignored{"missing_repository"}, nil
	}
	n, err := pyInt(number)
	if err != nil {
		return nil, nil, err
	}
	actor := ghLogin(payload["sender"])
	if actor == "" {
		actor = ghLogin(obj(payload["comment"])["user"])
	}
	var actorAny any
	if actor != "" {
		actorAny = actor
	}
	body := map[string]any{"delivery_id": deliveryID, "name": EventWorkflowDispatch, "actor": actorAny}
	return &Event{
		Repo: repo, Name: EventRebuild, Body: body, PRNumber: &n, Action: &command,
		DisplayTitle: pyStr(or(issue["title"], "")),
	}, nil, nil
}

// GitHubPRFacts：GitHub 的合并请求载荷里「编号」与「事件的更新时刻」在哪（引擎记 PR 头提交、
// 判断事件新旧时用；AtomGit 的读 object_attributes，见 engine.go）。
func GitHubPRFacts(payload map[string]any) (number any, updatedAt string) {
	pr := obj(payload["pull_request"])
	return or(payload["number"], pr["number"]), pyStr(or(pr["updated_at"], ""))
}
