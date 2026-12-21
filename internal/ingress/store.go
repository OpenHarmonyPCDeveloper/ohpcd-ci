package ingress

// 接入层自己的小库（SQLite）：投递账本 + run 回写台账。表结构与 Python 版完全相同
// （同一份 DDL）：已有 Python 版建好的库文件，Go 版要能直接打开。
//
// 控制面是 run 的事实来源；这里只记「哪个投递建出了哪些 run、回写走到哪一步」，
// 以及每个 PR 最近见过的头 SHA（AtomGit 的 update 事件在改标题 / 打标签时也会发，
// 头 SHA 不变——靠这张表区分「新提交」和「只是改了描述」）。
//
// 投递先落库再处理：HTTP 入口只负责验签 + 落库 + 回 2xx，解析、取 workflow、
// 建 run 都在后台循环里做，失败按退避重试。进程重启后没处理完的投递接着处理。
//
// Go 版比 Python 版多几列（deliveries 的 actor / rerun_root / rerun_seq / rerun_opts，deliveries 与 runs 的 provider，
// 见 goColumns）：打开小库时缺哪列补哪列。三张表的建表语句仍与 Python 版一字不差——Python 版打开 Go 版建的小库时，
// 多出来的列不碍事（它读行按键取，写行时列名写死）。
//
// 唯一改了表结构的是 pr_heads：主键从 (repo, pr_number) 变成 (provider, repo, pr_number)——两个平台上可以有同名
// 的仓库，同一个 PR 号的头提交不能串。打开小库时发现还是旧结构就整体搬一次（见 migratePRHeads）。
// Python 版打开搬过的小库时，它写 pr_heads 的 ON CONFLICT(repo, pr_number) 会报错（见 README 的降级办法）。

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	_ "modernc.org/sqlite" // 纯 Go 的 SQLite（无 cgo，交叉编译方式与 Runner 一致）
)

// deliveryIDMax：控制面对 delivery_id 的长度上限（超过是 422）。
const deliveryIDMax = 200

const schema = `
CREATE TABLE IF NOT EXISTS deliveries (
    delivery_id     TEXT PRIMARY KEY,
    source          TEXT NOT NULL,
    event_header    TEXT NOT NULL,
    repo            TEXT NOT NULL DEFAULT '',
    event_name      TEXT NOT NULL DEFAULT '',
    action          TEXT,
    head_sha        TEXT,
    pr_number       INTEGER,
    state           TEXT NOT NULL,
    reason          TEXT,
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL NOT NULL DEFAULT 0,
    payload         TEXT NOT NULL,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS deliveries_due ON deliveries(state, next_attempt_at);
CREATE INDEX IF NOT EXISTS deliveries_pr ON deliveries(repo, pr_number, created_at);

CREATE TABLE IF NOT EXISTS runs (
    run_id          TEXT PRIMARY KEY,
    delivery_id     TEXT NOT NULL,
    repo            TEXT NOT NULL,
    workflow_path   TEXT NOT NULL,
    run_number      INTEGER,
    pr_number       INTEGER,
    head_sha        TEXT,
    event_name      TEXT,
    status          TEXT,
    conclusion      TEXT,
    phase           TEXT NOT NULL DEFAULT '',   -- 已回写到的阶段：queued / running / final
    writeback       TEXT NOT NULL DEFAULT 'pending',   -- pending / done / skipped / failed
    comment_id      INTEGER,
    detail          TEXT,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS runs_writeback ON runs(writeback);

CREATE TABLE IF NOT EXISTS pr_heads (
    repo            TEXT NOT NULL,
    pr_number       INTEGER NOT NULL,
    head_sha        TEXT NOT NULL,
    event_at        TEXT,                 -- 该事件的 updated_at：晚到的旧事件不能把头 SHA 拨回去
    updated_at      TEXT NOT NULL,
    PRIMARY KEY (repo, pr_number)
);
`

// providerColumn：pr_heads 里记平台的列名（见 migratePRHeads）。
const providerColumn = "provider"

// prHeadsV2DDL：搬过之后的 pr_heads。与 Python 版的那张只差两处——多一列 provider，它进了主键。
const prHeadsV2DDL = `CREATE TABLE pr_heads_v2 (
    provider        TEXT NOT NULL,
    repo            TEXT NOT NULL,
    pr_number       INTEGER NOT NULL,
    head_sha        TEXT NOT NULL,
    event_at        TEXT,
    updated_at      TEXT NOT NULL,
    PRIMARY KEY (provider, repo, pr_number)
)`

// goColumns：Go 版自己的列（Python 版没有）。都可为空，旧记录与 webhook 投递读出来是缺省值。
//   - provider：这条投递 / 这个 run 属于哪个托管平台的仓库（atomgit / github …）。NULL = 不带平台的旧记录，算小库的
//     缺省平台（Store.fallback；Python 版只认一个平台，它记下的行都没有平台）；
//   - 其余四列只有手动触发与「重新运行」的投递才给。
var goColumns = []struct{ table, name, ddl string }{
	{"deliveries", "actor", "TEXT"},        // 事件的触发人：只有手动触发的投递（和它的「重新运行」）记——请求里的 actor；webhook 投递的在载荷里
	{"deliveries", "rerun_root", "TEXT"},   // 非空 = 这是一条「重新运行」的投递，值是被重新运行的那条（根）投递的编号
	{"deliveries", "rerun_seq", "INTEGER"}, // 同一根投递的第几次重新运行（从 1 起）
	{"deliveries", "rerun_opts", "TEXT"},   // 「重新运行」的可选项（发起人 / 只运行哪一个 workflow / 重新运行自哪个 run），一段 JSON
	{"deliveries", "provider", "TEXT"},     // 投递来自哪个平台的仓库；NULL = 缺省平台
	{"runs", "provider", "TEXT"},           // run 建自哪个平台的仓库；NULL = 缺省平台
}

// providerSQL：把可空的 provider 列归一成平台名的 SQL 片段（NULL / 空 = 缺省平台 Store.fallback）。
func (s *Store) providerSQL(column string) string {
	return "COALESCE(NULLIF(" + column + ", ''), '" + s.fallback + "')"
}

// platform：一个平台名的规范写法（去空白、转小写）；空 = 缺省平台。
func (s *Store) platform(provider string) string {
	if provider = strings.ToLower(strings.TrimSpace(provider)); provider != "" {
		return provider
	}
	return s.fallback
}

var (
	deliveryCols = map[string]bool{ // set_delivery 允许更新的列
		"repo": true, "event_name": true, "action": true, "head_sha": true, "pr_number": true,
		"state": true, "reason": true, "attempts": true, "next_attempt_at": true,
	}
	runCols = map[string]bool{ // set_run 允许更新的列
		"run_number": true, "status": true, "conclusion": true, "phase": true, "writeback": true,
		"comment_id": true, "detail": true,
	}
)

// Delivery：投递账本的一行（列与表一致）。Actor / RerunRoot / RerunSeq / RerunOpts / Provider 是 Go 版自己的列。
// Provider：这条投递来自哪个平台的仓库（atomgit / github …）；旧记录不带平台，读出来是缺省平台。
type Delivery struct {
	DeliveryID    string
	Source        string
	EventHeader   string
	Repo          string
	EventName     string
	Action        *string
	HeadSHA       *string
	PRNumber      *int64
	State         string
	Reason        *string
	Attempts      int64
	NextAttemptAt float64
	Payload       string
	CreatedAt     string
	UpdatedAt     string
	Actor         string // 手动触发的投递（和它的「重新运行」）：事件里的触发人
	RerunRoot     string // 「重新运行」的投递：被重新运行的根投递的编号
	RerunSeq      int64  // 「重新运行」的投递：同一根投递下的序号（从 1 起）
	RerunOpts     string // 「重新运行」的投递：这次重新运行的可选项（JSON，见 rerunOptions）
	Provider      string // 投递来自哪个平台的仓库；空 = 缺省平台（见 Store.platform）
}

// DeliveryItem：账本列表接口给出去的形状（不给 payload 与 next_attempt_at）。
type DeliveryItem struct {
	DeliveryID  string  `json:"delivery_id"`
	Source      string  `json:"source"`
	EventHeader string  `json:"event_header"`
	Repo        string  `json:"repo"`
	EventName   string  `json:"event_name"`
	Action      *string `json:"action"`
	HeadSHA     *string `json:"head_sha"`
	PRNumber    *int64  `json:"pr_number"`
	State       string  `json:"state"`
	Reason      *string `json:"reason"`
	Attempts    int64   `json:"attempts"`
	CreatedAt   string  `json:"created_at"`
	UpdatedAt   string  `json:"updated_at"`
}

// Item：列表接口用的投影（隐藏 payload）。
func (d *Delivery) Item() DeliveryItem {
	return DeliveryItem{
		DeliveryID: d.DeliveryID, Source: d.Source, EventHeader: d.EventHeader, Repo: d.Repo,
		EventName: d.EventName, Action: d.Action, HeadSHA: d.HeadSHA, PRNumber: d.PRNumber,
		State: d.State, Reason: d.Reason, Attempts: d.Attempts,
		CreatedAt: d.CreatedAt, UpdatedAt: d.UpdatedAt,
	}
}

// Run：run 回写台账的一行（列与表一致；列表 / sync 接口原样给出去）。
// Provider 是 Go 版自己的列，不给出去（接口的形状与 Python 版一致）；旧记录不带平台，读出来是缺省平台。
type Run struct {
	RunID        string  `json:"run_id"`
	DeliveryID   string  `json:"delivery_id"`
	Repo         string  `json:"repo"`
	WorkflowPath string  `json:"workflow_path"`
	RunNumber    *int64  `json:"run_number"`
	PRNumber     *int64  `json:"pr_number"`
	HeadSHA      *string `json:"head_sha"`
	EventName    *string `json:"event_name"`
	Status       *string `json:"status"`
	Conclusion   *string `json:"conclusion"`
	Phase        string  `json:"phase"`
	Writeback    string  `json:"writeback"`
	CommentID    *int64  `json:"comment_id"`
	Detail       *string `json:"detail"`
	CreatedAt    string  `json:"created_at"`
	UpdatedAt    string  `json:"updated_at"`
	Provider     string  `json:"-"` // run 建自哪个平台的仓库；空 = 缺省平台（见 Store.platform）
}

// Store：单个连接串行访问（一把锁 + 一个连接）。
type Store struct {
	mu sync.Mutex
	db *sql.DB
	// fallback：不带平台的旧记录（Python 版记下的行、补列之前写的行）算哪个平台。接入层传配置里的 repo_provider。
	// 它会拼进 SQL（providerSQL），所以只能是 providerRe 放行的小写字母数字
	fallback string
}

// OpenStore 打开（或新建）小库：建父目录、WAL、建表。
// defaultProvider：不带平台的旧记录算哪个平台（见 Store.fallback）；不给 = atomgit。
func OpenStore(path string, defaultProvider ...string) (*Store, error) {
	fallback := SourceAtomGit
	if len(defaultProvider) > 0 && strings.TrimSpace(defaultProvider[0]) != "" {
		fallback = strings.ToLower(strings.TrimSpace(defaultProvider[0]))
	}
	if !providerRe.MatchString(fallback) {
		return nil, fmt.Errorf("小库的缺省平台必须是 provider 规矩内的小写字母数字")
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("建小库目录 %s: %w", dir, err)
		}
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	// 单连接：写与写之间天然串行，不依赖 SQLite 的 busy 等待
	db.SetMaxOpenConns(1)
	db.SetConnMaxIdleTime(0)
	db.SetConnMaxLifetime(0)
	s := &Store{db: db, fallback: fallback}
	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=NORMAL",
		"PRAGMA busy_timeout=5000",
	} {
		if _, err := db.Exec(pragma); err != nil {
			db.Close()
			return nil, fmt.Errorf("%s: %w", pragma, err)
		}
	}
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("建表: %w", err)
	}
	if err := s.addGoColumns(); err != nil {
		db.Close()
		return nil, err
	}
	if err := s.migratePRHeads(); err != nil {
		db.Close()
		return nil, err
	}
	// 漏事件对账自己的两张表（Go 版自己的，见 reconcile.go）；Python 版打开同一个账本时不认识它们，也不受影响
	if _, err := db.Exec(reconSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("建对账的表: %w", err)
	}
	return s, nil
}

// addGoColumns：Go 版自己的列，缺哪列补哪列（Python 版建的小库第一次被 Go 版打开时走这里；补过一次就不再动）。
func (s *Store) addGoColumns() error {
	for _, table := range []string{"deliveries", "runs"} {
		have, err := s.tableColumns(table)
		if err != nil {
			return err
		}
		for _, c := range goColumns {
			if c.table != table || have[c.name] {
				continue
			}
			if _, err := s.db.Exec("ALTER TABLE " + table + " ADD COLUMN " + c.name + " " + c.ddl); err != nil {
				return fmt.Errorf("给 %s 补列 %s: %w", table, c.name, err)
			}
		}
	}
	return nil
}

// tableColumns：一张表现有的列名。
func (s *Store) tableColumns(table string) (map[string]bool, error) {
	rows, err := s.db.Query("PRAGMA table_info(" + table + ")")
	if err != nil {
		return nil, fmt.Errorf("查 %s 的列: %w", table, err)
	}
	defer rows.Close()
	have := map[string]bool{}
	for rows.Next() {
		var cid, notNull, pk int
		var name, typ string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
			return nil, fmt.Errorf("读 %s 的列: %w", table, err)
		}
		have[name] = true
	}
	return have, rows.Err()
}

// migratePRHeads：pr_heads 还是旧结构（主键 (repo, pr_number)，没有 provider 列）时搬成新的（见 prHeadsV2DDL）。
// 旧行的平台记小库的缺省平台（Python 版只认一个平台）。新建的小库也走这里一次（建表语句仍是 Python 版的那一份）。
// 搬完之后不再动；三步在同一次持锁里做完。
func (s *Store) migratePRHeads() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	have, err := s.tableColumns("pr_heads")
	if err != nil {
		return err
	}
	if have[providerColumn] {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("搬 pr_heads: %w", err)
	}
	_, err = tx.Exec(prHeadsV2DDL)
	if err == nil {
		_, err = tx.Exec("INSERT INTO pr_heads_v2 (" + providerColumn + ", repo, pr_number, head_sha, event_at, updated_at) " +
			"SELECT '" + s.fallback + "', repo, pr_number, head_sha, event_at, updated_at FROM pr_heads")
	}
	if err == nil {
		_, err = tx.Exec("DROP TABLE pr_heads")
	}
	if err == nil {
		_, err = tx.Exec("ALTER TABLE pr_heads_v2 RENAME TO pr_heads")
	}
	if err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("搬 pr_heads: %w", err)
	}
	return tx.Commit()
}

func (s *Store) Close() error { return s.db.Close() }

// now：与 Python 版同一格式（UTC、秒精度、+00:00）。
func now() string { return wallClock().UTC().Format("2006-01-02T15:04:05+00:00") }

// arg：把 Go 值变成 SQL 参数。指针为空 → NULL（与 None 一样）。
func arg(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case *string:
		if x == nil {
			return nil
		}
		return *x
	case *int64:
		if x == nil {
			return nil
		}
		return *x
	case string, int64, int, float64:
		return x
	}
	return pyStr(v)
}

// bindArgs：带孤立代理字符的字串按 UTF-8 严格编码会失败（相当于 UnicodeEncodeError），这样的投递 / run 记成
// internal_error。这里在绑定前拦下：坏字串进不了小库，列表接口也就不会因为一行坏数据整个 500。
func bindArgs(args []any) error {
	for _, a := range args {
		var s string
		switch x := a.(type) {
		case string:
			s = x
		case *string:
			if x == nil {
				continue
			}
			s = *x
		default:
			continue
		}
		if err := encodeUTF8(s); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) exec(sqlText string, args ...any) (sql.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := bindArgs(args); err != nil {
		return nil, err
	}
	return s.db.Exec(sqlText, args...)
}

func (s *Store) query(sqlText string, args ...any) ([]map[string]any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := bindArgs(args); err != nil {
		return nil, err
	}
	rows, err := s.db.Query(sqlText, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out []map[string]any
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		m := make(map[string]any, len(cols))
		for i, c := range cols {
			m[c] = vals[i]
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func cellStr(m map[string]any, key string) string {
	if v, ok := m[key]; ok && v != nil {
		return pyStr(v)
	}
	return ""
}

func cellInt(m map[string]any, key string) int64 {
	if v, ok := m[key]; ok && v != nil {
		if i, err := pyInt(v); err == nil {
			return i
		}
	}
	return 0
}

func cellFloat(m map[string]any, key string) float64 {
	switch v := m[key].(type) {
	case float64:
		return v
	case int64:
		return float64(v)
	}
	return 0
}

func (s *Store) deliveryFrom(m map[string]any) *Delivery {
	return &Delivery{
		DeliveryID:    cellStr(m, "delivery_id"),
		Source:        cellStr(m, "source"),
		EventHeader:   cellStr(m, "event_header"),
		Repo:          cellStr(m, "repo"),
		EventName:     cellStr(m, "event_name"),
		Action:        asString(m["action"]),
		HeadSHA:       asString(m["head_sha"]),
		PRNumber:      asInt64(m["pr_number"]),
		State:         cellStr(m, "state"),
		Reason:        asString(m["reason"]),
		Attempts:      cellInt(m, "attempts"),
		NextAttemptAt: cellFloat(m, "next_attempt_at"),
		Payload:       cellStr(m, "payload"),
		CreatedAt:     cellStr(m, "created_at"),
		UpdatedAt:     cellStr(m, "updated_at"),
		Actor:         cellStr(m, "actor"),
		RerunRoot:     cellStr(m, "rerun_root"),
		RerunSeq:      cellInt(m, "rerun_seq"),
		RerunOpts:     cellStr(m, "rerun_opts"),
		Provider:      s.platform(cellStr(m, "provider")),
	}
}

func (s *Store) runFrom(m map[string]any) *Run {
	return &Run{
		RunID:        cellStr(m, "run_id"),
		DeliveryID:   cellStr(m, "delivery_id"),
		Repo:         cellStr(m, "repo"),
		WorkflowPath: cellStr(m, "workflow_path"),
		RunNumber:    asInt64(m["run_number"]),
		PRNumber:     asInt64(m["pr_number"]),
		HeadSHA:      asString(m["head_sha"]),
		EventName:    asString(m["event_name"]),
		Status:       asString(m["status"]),
		Conclusion:   asString(m["conclusion"]),
		Phase:        cellStr(m, "phase"),
		Writeback:    cellStr(m, "writeback"),
		CommentID:    asInt64(m["comment_id"]),
		Detail:       asString(m["detail"]),
		CreatedAt:    cellStr(m, "created_at"),
		UpdatedAt:    cellStr(m, "updated_at"),
		Provider:     s.platform(cellStr(m, "provider")),
	}
}

// updateSQL：列清单 → UPDATE 语句；只认白名单里的列（列名拼进 SQL 前先过白名单）。
func updateSQL(table string, allowed map[string]bool, fields map[string]any, key string) (string, []any, error) {
	if len(fields) == 0 {
		return "", nil, &ValueError{Msg: "没有要更新的字段"}
	}
	var bad []string
	names := make([]string, 0, len(fields))
	for name := range fields {
		if !allowed[name] {
			bad = append(bad, name)
			continue
		}
		names = append(names, name)
	}
	if len(bad) > 0 {
		sort.Strings(bad)
		return "", nil, &ValueError{Msg: fmt.Sprintf("%s 不认识的字段: %v", table, bad)}
	}
	sort.Strings(names)
	sets := make([]string, 0, len(names))
	args := make([]any, 0, len(names)+2)
	for _, n := range names {
		sets = append(sets, n+" = ?")
		args = append(args, arg(fields[n]))
	}
	args = append(args, now(), key)
	return fmt.Sprintf("UPDATE %s SET %s, updated_at = ? WHERE %s = ?", table, strings.Join(sets, ", "), keyName(table)), args, nil
}

func keyName(table string) string {
	if table == "runs" {
		return "run_id"
	}
	return "delivery_id"
}

// ── 投递 ───────────────────────────────────────────────────

// DeliveryInsert：落一条投递要给的值（repo / event_name 缺省空串，其余缺省 NULL）。
// Actor / RerunRoot / RerunSeq / RerunOpts / Provider 是 Go 版自己的列。Provider 空 = 不记（读出来是缺省平台）。
type DeliveryInsert struct {
	DeliveryID  string
	Source      string
	EventHeader string
	Repo        string
	EventName   string
	Action      *string
	HeadSHA     *string
	PRNumber    *int64
	Payload     string
	Actor       string
	RerunRoot   string
	RerunSeq    int64
	RerunOpts   string
	Provider    string
}

const insertDeliverySQL = "INSERT OR IGNORE INTO deliveries (delivery_id, source, event_header, repo, event_name, action, " +
	"head_sha, pr_number, state, reason, attempts, next_attempt_at, payload, created_at, updated_at, " +
	"actor, rerun_root, rerun_seq, rerun_opts, provider) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"

// deliveryArgs：与 insertDeliverySQL 的占位符一一对应。Go 版那几列为空的都记 NULL（读出来还是缺省值，旧记录也一样）。
func deliveryArgs(d DeliveryInsert, ts string) []any {
	var actor, root, opts, provider any
	if d.Actor != "" {
		actor = d.Actor
	}
	if d.RerunRoot != "" {
		root = d.RerunRoot
	}
	if d.RerunOpts != "" {
		opts = d.RerunOpts
	}
	if d.Provider != "" {
		provider = providerOf(d.Provider)
	}
	var seq any
	if d.RerunSeq != 0 {
		seq = d.RerunSeq
	}
	return []any{
		d.DeliveryID, d.Source, d.EventHeader, d.Repo, d.EventName, arg(d.Action), arg(d.HeadSHA),
		arg(d.PRNumber), "received", nil, 0, 0, d.Payload, ts, ts, actor, root, seq, opts, provider,
	}
}

// InsertDelivery 落一条投递。返回 false = 同一 delivery_id 已经收过（重投）。
func (s *Store) InsertDelivery(d DeliveryInsert) (bool, error) {
	res, err := s.exec(insertDeliverySQL, deliveryArgs(d, now())...)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// ── 外来的投递：按「仓库 + 投递编号」查重 ───────────────────────

// scopedMax：scopedDeliveryID 里「平台/仓库」这一段最长留多少字符。真名的仓库离这个数很远，到不了的只是载荷里
// 乱写的仓库（实例级密钥的地址上谁都能往载荷里写仓库）。
const scopedMax = 120

// InsertWebhookDelivery：外来的投递（两条 webhook 路由收到的）落账本，查重按「仓库 + 投递编号」——同一个仓库把同一个
// 编号再发一次才是重发。账本的主键只有编号一列，所以平时这一行仍按调用方给的编号落（对外的应答、控制面收到的
// delivery_id、重放与重新运行用的编号都照旧）；只有这个编号已经被**别的仓库**的投递占了，才换成
// 「平台/仓库:原编号」（scopedDeliveryID）落进去——不能因为别的仓库先发过一个同编号的投递，这一条就被当成重发丢掉。
//
// → (账本里实际用的编号, 是否新落下)。repo 是这条投递所属的仓库：按密钥编号的地址是密钥所属的仓库，实例级密钥的地址
// 是载荷里的仓库；认不出来给空串（那种投递后面会被忽略，照旧按重发算）。
func (s *Store) InsertWebhookDelivery(d DeliveryInsert, repo string) (string, bool, error) {
	inserted, err := s.InsertDelivery(d)
	if err != nil || inserted {
		return d.DeliveryID, inserted, err
	}
	if same, err := s.sameWebhookDelivery(d.DeliveryID, repo, d.Provider, d.Payload); err != nil || same {
		return d.DeliveryID, false, err
	}
	// 换一个带仓库的编号落。它也可能已经被占：调用方给的编号里本来就能带斜杠和冒号，谁都能抢先发一个长得一样的
	// 进来。占着的不是这条投递就接着试 -2、-3 …（同 insertReconciled）：不能因为编号被占就把这条投递当成重发丢掉
	scoped := scopedDeliveryID(d.Provider, repo, d.DeliveryID)
	for n := 1; ; n++ {
		id := scoped
		if n > 1 {
			id = scoped + "-" + strconv.Itoa(n)
		}
		d.DeliveryID = id
		inserted, err := s.InsertDelivery(d)
		if err != nil || inserted {
			return id, inserted, err
		}
		if same, err := s.sameWebhookDelivery(id, repo, d.Provider, d.Payload); err != nil || same {
			return id, false, err
		}
	}
}

// sameWebhookDelivery：账本里占着 deliveryID 的那一行，是不是 repo 这个仓库把这条投递又发了一遍。
// 仓库列是处理投递时才填的：还没处理到的行、处理时被忽略的行（不带 push / 合并请求事件的载荷）都还是空的，
// 这时从它留下的载荷里认仓库（读的字段与归一化相同，见 repoNameOf）。不然的话，先发一条会被忽略的载荷就能把一个
// 编号占成「不知道是哪个仓库的」，别的仓库后面用同一个编号发来的真实投递就被当成重发了。
// 两边有一边认不出仓库时退回去按内容比：内容一字不差才算同一条。
func (s *Store) sameWebhookDelivery(deliveryID, repo, provider, payload string) (bool, error) {
	if repo == "" {
		return true, nil // 来的这条认不出仓库：后面会被忽略，按重发算不吃亏
	}
	existing, err := s.GetDelivery(deliveryID)
	if err != nil || existing == nil {
		return false, err
	}
	owner := existing.Repo
	if owner == "" {
		owner = webhookRepoOf(s.platform(existing.Provider), existing.Payload)
	}
	if owner == "" {
		return existing.Payload == payload, nil
	}
	return strings.EqualFold(owner, repo) && s.platform(existing.Provider) == providerOf(provider), nil
}

// webhookRepoOf：账本里一条投递的载荷 → 它所属的仓库；载荷解不开、或者里面没有仓库 → 空串。
func webhookRepoOf(provider, payload string) string {
	decoded, err := decodeJSONLimit([]byte(payload), webhookBodyDepth)
	if err != nil {
		return ""
	}
	m, _ := decoded.(map[string]any)
	if m == nil {
		return ""
	}
	return repoNameOf(provider, m)
}

// scopedDeliveryID：别的仓库已经占了调用方给的编号时，这一条投递在账本里用的编号——「平台/仓库:原编号」。
// 仓库要带上平台：两个平台上可以有同名的仓库，是两个仓库。仓库名转小写（同一个仓库在载荷里大小写可以不一样）。
//
// 编号只能有 CleanDeliveryID 放行的字符、不超过 deliveryIDMax（控制面对 delivery_id 的要求）。仓库名里有别的字符、
// 或者拼起来放不下时，截短的那一段后面接一段摘要：只截短的话，前半截相同的两个仓库名（两个编号）会落成同一个编号。
func scopedDeliveryID(provider, repo, deliveryID string) string {
	const (
		tail = 6 // 给后面的 -<序号> 留的地方（见 InsertWebhookDelivery）
		sum  = 9 // 摘要连同它前面的连字符
	)
	scope := providerOf(provider) + "/" + strings.ToLower(repo)
	if shown := CleanDeliveryID(scope); shown != scope || len(shown) > scopedMax {
		scope = trunc(shown, scopedMax-sum) + "-" + scopeDigest(scope)
	}
	id := deliveryID
	if room := deliveryIDMax - tail - len(scope) - 1; len(id) > room {
		id = trunc(id, room-sum) + "-" + scopeDigest(deliveryID)
	}
	return scope + ":" + id
}

// scopeDigest：一段文字的摘要，8 个十六进制字符（见 scopedDeliveryID）。
func scopeDigest(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:4])
}

// rerunDeliveryID：「重新运行」的投递编号——<根投递编号>.rerun-<序号>。控制面要求 delivery_id 不超过 200 个字符，
// 根编号太长时截短它给序号让地方（账本里的编号都是 CleanDeliveryID 放行的 ASCII，按字节截不坏）。
func rerunDeliveryID(root string, seq int64) string {
	suffix := fmt.Sprintf(".rerun-%d", seq)
	if len(root)+len(suffix) > deliveryIDMax {
		root = root[:deliveryIDMax-len(suffix)]
	}
	return root + suffix
}

// InsertRerun：落一条「重新运行」的投递，编号现分配：以被重新运行的根投递（rootID）的编号打底，接 .rerun-<序号>。
// 查这个根已经用到第几个序号、看编号有没有被占、落行，三步在同一次持锁里做完——同一根投递并发重新运行
// 也各拿到不同的编号。行的载荷、事件头、仓库、事件名、PR 号照 blueprint 抄；提交号、事件触发人与这次重新运行的
// 可选项用这一次的（sha / actor / opts）。
// → 新的那一行（state 是 received）。
func (s *Store) InsertRerun(blueprint *Delivery, rootID, sha, actor, opts string) (*Delivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var used int64
	if err := s.db.QueryRow("SELECT COALESCE(MAX(rerun_seq), 0) FROM deliveries WHERE rerun_root = ?", rootID).Scan(&used); err != nil {
		return nil, err
	}
	seq, id := used, ""
	for {
		seq++
		id = rerunDeliveryID(rootID, seq)
		var taken int
		if err := s.db.QueryRow("SELECT COUNT(*) FROM deliveries WHERE delivery_id = ?", id).Scan(&taken); err != nil {
			return nil, err
		}
		if taken == 0 {
			break // 编号被别的投递占了（根编号截短后撞上、或者发送方凑巧用了这个名字）就顺延一个序号
		}
	}
	ts := now()
	args := deliveryArgs(DeliveryInsert{
		DeliveryID: id, Source: blueprint.Source, EventHeader: blueprint.EventHeader, Repo: blueprint.Repo,
		EventName: blueprint.EventName, Action: blueprint.Action, HeadSHA: strp(sha), PRNumber: blueprint.PRNumber,
		Payload: blueprint.Payload, Actor: actor, RerunRoot: rootID, RerunSeq: seq, RerunOpts: opts,
		Provider: blueprint.Provider,
	}, ts)
	if err := bindArgs(args); err != nil {
		return nil, err
	}
	if _, err := s.db.Exec(insertDeliverySQL, args...); err != nil {
		return nil, err
	}
	return &Delivery{
		DeliveryID: id, Source: blueprint.Source, EventHeader: blueprint.EventHeader, Repo: blueprint.Repo,
		EventName: blueprint.EventName, Action: blueprint.Action, HeadSHA: strp(sha), PRNumber: blueprint.PRNumber,
		State: "received", Payload: blueprint.Payload, CreatedAt: ts, UpdatedAt: ts,
		Actor: actor, RerunRoot: rootID, RerunSeq: seq, RerunOpts: opts, Provider: blueprint.Provider,
	}, nil
}

func (s *Store) GetDelivery(deliveryID string) (*Delivery, error) {
	rows, err := s.query("SELECT * FROM deliveries WHERE delivery_id = ?", deliveryID)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return s.deliveryFrom(rows[0]), nil
}

// DueDeliveries：到期的投递（received / retry）。rowid = 到达顺序（created_at 只有秒级精度）。
func (s *Store) DueDeliveries(nowTS float64, limit int) ([]*Delivery, error) {
	rows, err := s.query(
		"SELECT * FROM deliveries WHERE state IN ('received', 'retry') "+
			"AND next_attempt_at <= ? ORDER BY rowid LIMIT ?", nowTS, limit,
	)
	if err != nil {
		return nil, err
	}
	out := make([]*Delivery, 0, len(rows))
	for _, r := range rows {
		out = append(out, s.deliveryFrom(r))
	}
	return out, nil
}

// SetDelivery 更新一条投递（只认白名单列；顺带刷新 updated_at）。
func (s *Store) SetDelivery(deliveryID string, fields map[string]any) error {
	sqlText, args, err := updateSQL("deliveries", deliveryCols, fields, deliveryID)
	if err != nil {
		return err
	}
	_, err = s.exec(sqlText, args...)
	return err
}

// LatestPRDelivery：某个平台上某个 PR 最近一次 pull_request 投递（/rebuild 以它为蓝本重投）。
// 不限最终状态：那次因为 `on:` 没匹配被忽略的，头 SHA 仍是这个 PR 最新的。
// 但被判为晚到的旧事件（stale_event）不算——它的头 SHA 是过时的。
func (s *Store) LatestPRDelivery(provider, repo string, prNumber int64) (*Delivery, error) {
	rows, err := s.query(
		"SELECT * FROM deliveries WHERE "+s.providerSQL("provider")+" = ? AND repo = ? AND pr_number = ? "+
			"AND event_name = 'pull_request' AND reason IS NOT 'stale_event' "+
			"ORDER BY rowid DESC LIMIT 1", s.platform(provider), repo, prNumber,
	)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return s.deliveryFrom(rows[0]), nil
}

// PRDeliveryAtHead：某个平台上某个 PR 在指定头 SHA 上最近一次 pull_request 投递（「重新运行」一条 /rebuild 评论建的投递时，
// 以它为事件的蓝本）。与 LatestPRDelivery 同一口径：不算被判为晚到的旧事件（stale_event）的那些。
func (s *Store) PRDeliveryAtHead(provider, repo string, prNumber int64, headSHA string) (*Delivery, error) {
	rows, err := s.query(
		"SELECT * FROM deliveries WHERE "+s.providerSQL("provider")+" = ? AND repo = ? AND pr_number = ? AND event_name = 'pull_request' "+
			"AND head_sha = ? AND reason IS NOT 'stale_event' ORDER BY rowid DESC LIMIT 1",
		s.platform(provider), repo, prNumber, headSHA,
	)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return s.deliveryFrom(rows[0]), nil
}

// ListDeliveries：账本列表（新到旧）。
func (s *Store) ListDeliveries(limit int) ([]*Delivery, error) {
	rows, err := s.query(
		"SELECT delivery_id, source, event_header, repo, event_name, action, head_sha, pr_number, state, "+
			"reason, attempts, created_at, updated_at, provider FROM deliveries "+
			"ORDER BY created_at DESC, delivery_id DESC LIMIT ?", limit,
	)
	if err != nil {
		return nil, err
	}
	out := make([]*Delivery, 0, len(rows))
	for _, r := range rows {
		out = append(out, s.deliveryFrom(r))
	}
	return out, nil
}

// RepoRef：账本里出现过一个仓库（哪个平台、叫什么）。
type RepoRef struct {
	Provider string
	Repo     string
}

// ListRepos：账本里出现过的仓库（平台 + 名字，去重，按平台、名字排序）。定时器在 atomgit 模式下靠它知道有哪些仓库——
// 接入层手里只有收过事件 / 被手动触发过的仓库（仓库密钥在控制面，这里不存）。
func (s *Store) ListRepos() ([]RepoRef, error) {
	rows, err := s.query("SELECT DISTINCT " + s.providerSQL("provider") + " AS provider, repo FROM deliveries " +
		"WHERE repo != '' ORDER BY provider, repo")
	if err != nil {
		return nil, err
	}
	out := make([]RepoRef, 0, len(rows))
	for _, r := range rows {
		out = append(out, RepoRef{Provider: cellStr(r, "provider"), Repo: cellStr(r, "repo")})
	}
	return out, nil
}

// RepoSeen：这个平台上的这个仓库在账本里出现过没有。仓库名不分大小写——控制面存的是小写，账本这边是事件里带来的写法。
// 按提交取源码包的接口在 atomgit 模式下只认这样的仓库（见 archive.go）。
func (s *Store) RepoSeen(provider, repo string) (bool, error) {
	rows, err := s.query("SELECT 1 AS seen FROM deliveries WHERE repo != '' AND "+s.providerSQL("provider")+
		" = ? AND LOWER(repo) = LOWER(?) LIMIT 1", s.platform(provider), repo)
	if err != nil || len(rows) == 0 {
		return false, err
	}
	return true, nil
}

// RepoProvider：账本里这个仓库最近一次投递所在的平台（手动触发、取源码包这些不带平台的调用靠它判断仓库在哪个平台）。
// 没带平台就记下的旧投递算缺省平台。这个仓库没出现过 → ("", false, nil)。
func (s *Store) RepoProvider(repo string) (string, bool, error) {
	rows, err := s.query("SELECT "+s.providerSQL("provider")+" AS provider FROM deliveries WHERE repo != '' "+
		"AND LOWER(repo) = LOWER(?) ORDER BY rowid DESC LIMIT 1", repo)
	if err != nil || len(rows) == 0 {
		return "", false, err
	}
	return cellStr(rows[0], "provider"), true, nil
}

// CommitProvider：账本里这个仓库的这个提交号是在哪个平台上跑过的（最近一条 run 的平台；run 没带平台的顺着它那条投递算）。
// 控制面取源码包时只给仓库名与提交号：两个平台上有同名仓库时，按提交号反查比「这个仓库最近一次投递的平台」准。
// 这个提交没跑过 → ("", false, nil)。
func (s *Store) CommitProvider(repo, sha string) (string, bool, error) {
	rows, err := s.query("SELECT COALESCE(NULLIF(runs.provider, ''), "+s.providerSQL("deliveries.provider")+") AS provider "+
		"FROM runs LEFT JOIN deliveries ON deliveries.delivery_id = runs.delivery_id "+
		"WHERE LOWER(runs.repo) = LOWER(?) AND LOWER(runs.head_sha) = LOWER(?) ORDER BY runs.rowid DESC LIMIT 1", repo, sha)
	if err != nil || len(rows) == 0 {
		return "", false, err
	}
	return cellStr(rows[0], "provider"), true, nil
}

// LastScheduleFire：某个（仓库、工作流、cron）最近一次定时触发的投递编号（编号的末尾就是触发时刻，见 scheduleID）。
// 一次都没触发过 → ("", false, nil)。
func (s *Store) LastScheduleFire(prefix string) (string, bool, error) {
	rows, err := s.query("SELECT MAX(delivery_id) AS last_fire FROM deliveries WHERE delivery_id LIKE ?", prefix+"-%")
	if err != nil || len(rows) == 0 {
		return "", false, err
	}
	last := cellStr(rows[0], "last_fire")
	return last, last != "", nil
}

// ── run 回写台账 ───────────────────────────────────────────

// RunInsert：建 run 时落的值。Provider 空 = 不记（NULL）——按平台查的时候先顺着它那条投递的平台算，再退到缺省平台
// （同 Python 版留下的旧账本；引擎建 run 时总是把投递的平台原样记上）。
type RunInsert struct {
	RunID        string
	DeliveryID   string
	Repo         string
	WorkflowPath string
	RunNumber    *int64
	PRNumber     *int64
	HeadSHA      *string
	EventName    *string
	Provider     string
}

// UpsertRun：第一次见到一个 run；再见到只刷新状态 / 结论 / 更新时间。
func (s *Store) UpsertRun(r RunInsert) error {
	ts := now()
	var provider any
	if p := strings.ToLower(strings.TrimSpace(r.Provider)); p != "" {
		provider = p
	}
	_, err := s.exec(
		// 再见到同一个 run：状态 / 结论刷成 NULL（紧接着由 set_run 写上最新值），回写进度不动
		"INSERT INTO runs (run_id, delivery_id, repo, workflow_path, run_number, pr_number, head_sha, "+
			"event_name, phase, writeback, created_at, updated_at, provider) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 'pending', ?, ?, ?) "+
			"ON CONFLICT(run_id) DO UPDATE SET status = excluded.status, "+
			"conclusion = excluded.conclusion, updated_at = excluded.updated_at",
		r.RunID, r.DeliveryID, r.Repo, r.WorkflowPath, arg(r.RunNumber), arg(r.PRNumber),
		arg(r.HeadSHA), arg(r.EventName), ts, ts, provider,
	)
	return err
}

func (s *Store) GetRun(runID string) (*Run, error) {
	rows, err := s.query("SELECT * FROM runs WHERE run_id = ?", runID)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return s.runFrom(rows[0]), nil
}

// SetRun 更新一条 run 台账（只认白名单列；顺带刷新 updated_at）。
func (s *Store) SetRun(runID string, fields map[string]any) error {
	sqlText, args, err := updateSQL("runs", runCols, fields, runID)
	if err != nil {
		return err
	}
	_, err = s.exec(sqlText, args...)
	return err
}

// PendingRuns：还没回写完的 run。
func (s *Store) PendingRuns(limit int) ([]*Run, error) {
	return s.runList(
		"SELECT * FROM runs WHERE writeback = 'pending' ORDER BY created_at, run_id LIMIT ?", limit)
}

// OpenRunsForPR：同一平台上同一个 PR 上还没回写完的其它 run（新 run 建立后用来取消旧 SHA 的）。
// 平台以 run 这一行记的为准；没记的退回去看它所属的那条投递（同 RunsForCommit）。
func (s *Store) OpenRunsForPR(provider, repo string, prNumber int64, excludeRunID string) ([]*Run, error) {
	return s.runList(
		"SELECT runs.* FROM runs LEFT JOIN deliveries ON deliveries.delivery_id = runs.delivery_id "+
			"WHERE COALESCE(NULLIF(runs.provider, ''), "+s.providerSQL("deliveries.provider")+") = ? "+
			"AND runs.repo = ? AND runs.pr_number = ? AND runs.run_id <> ? AND runs.writeback = 'pending'",
		s.platform(provider), repo, prNumber, excludeRunID)
}

// RunsForDelivery：一个投递建出的 run（按建立顺序）。
func (s *Store) RunsForDelivery(deliveryID string) ([]*Run, error) {
	return s.runList("SELECT * FROM runs WHERE delivery_id = ? ORDER BY rowid", deliveryID)
}

// RunsForCommit：同一平台上同一个 PR 上同一个头提交建出的全部 run（按建立顺序）——回写时按它把一个提交上的全部构建
// 列进同一条评论（一个合并请求事件会建出多个 run，分属几条投递：重新运行、/rebuild 各是一条）。
// 提交号与 PR 号以 run 这一行记的为准；这一行没记的（更早的账本里可能出现的空值）退回去看它所属的那条投递。
// 仓库名不分大小写：控制面存的是小写，账本这边是事件里带来的写法，两边对同一个仓库的写法可能不一样。
func (s *Store) RunsForCommit(provider, repo string, prNumber int64, headSHA string) ([]*Run, error) {
	return s.runList(
		"SELECT runs.* FROM runs LEFT JOIN deliveries ON deliveries.delivery_id = runs.delivery_id "+
			"WHERE LOWER(runs.repo) = LOWER(?) AND COALESCE(runs.pr_number, deliveries.pr_number) = ? "+
			"AND COALESCE(NULLIF(runs.head_sha, ''), NULLIF(deliveries.head_sha, ''), '') = ? "+
			"AND COALESCE(NULLIF(runs.provider, ''), "+s.providerSQL("deliveries.provider")+") = ? ORDER BY runs.rowid",
		repo, prNumber, headSHA, s.platform(provider),
	)
}

// ListRuns：台账列表（新到旧）。
func (s *Store) ListRuns(limit int) ([]*Run, error) {
	return s.runList("SELECT * FROM runs ORDER BY created_at DESC, run_id DESC LIMIT ?", limit)
}

func (s *Store) runList(sqlText string, args ...any) ([]*Run, error) {
	rows, err := s.query(sqlText, args...)
	if err != nil {
		return nil, err
	}
	out := make([]*Run, 0, len(rows))
	for _, r := range rows {
		out = append(out, s.runFrom(r))
	}
	return out, nil
}

// ── PR 头 SHA ──────────────────────────────────────────────

// PRHeadRow：某个平台上某个 PR 已记的头 SHA 与那条事件的 updated_at；没记过 → ok=false。
func (s *Store) PRHeadRow(provider, repo string, prNumber int64) (headSHA string, eventAt *string, ok bool, err error) {
	rows, err := s.query("SELECT head_sha, event_at FROM pr_heads WHERE "+providerColumn+" = ? AND repo = ? AND pr_number = ?",
		s.platform(provider), repo, prNumber)
	if err != nil || len(rows) == 0 {
		return "", nil, false, err
	}
	return cellStr(rows[0], "head_sha"), asString(rows[0]["event_at"]), true, nil
}

// PRHead：某个平台上某个 PR 最近见过的头 SHA；没记过 → nil。
func (s *Store) PRHead(provider, repo string, prNumber int64) (*string, error) {
	sha, _, ok, err := s.PRHeadRow(provider, repo, prNumber)
	if err != nil || !ok {
		return nil, err
	}
	return &sha, nil
}

// SetPRHead 记某个平台上某个 PR 的头 SHA（event_at 空串记 NULL）。
func (s *Store) SetPRHead(provider, repo string, prNumber int64, headSHA, eventAt string) error {
	var at any
	if eventAt != "" {
		at = eventAt
	}
	_, err := s.exec(
		"INSERT INTO pr_heads ("+providerColumn+", repo, pr_number, head_sha, event_at, updated_at) VALUES (?, ?, ?, ?, ?, ?) "+
			"ON CONFLICT("+providerColumn+", repo, pr_number) DO UPDATE SET head_sha = excluded.head_sha, "+
			"event_at = excluded.event_at, updated_at = excluded.updated_at",
		s.platform(provider), repo, prNumber, headSHA, at, now(),
	)
	return err
}
