package history

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

type Store struct{ db *sql.DB }

func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "usage-sessions.sqlite")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = f.Chmod(0600); err != nil {
		f.Close()
		return nil, err
	}
	if err = f.Close(); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err = db.Exec(`PRAGMA busy_timeout=5000; CREATE TABLE IF NOT EXISTS sessions (id TEXT PRIMARY KEY, last_activity INTEGER NOT NULL, data BLOB NOT NULL); CREATE INDEX IF NOT EXISTS sessions_activity ON sessions(last_activity); CREATE TABLE IF NOT EXISTS seen (id TEXT PRIMARY KEY, key_id TEXT NOT NULL); CREATE INDEX IF NOT EXISTS seen_key ON seen(key_id); CREATE TABLE IF NOT EXISTS aggregates (id TEXT PRIMARY KEY, anonymous INTEGER NOT NULL, data BLOB NOT NULL); CREATE INDEX IF NOT EXISTS aggregates_anonymous ON aggregates(anonymous); CREATE TABLE IF NOT EXISTS keys (id TEXT PRIMARY KEY, alias TEXT NOT NULL)`); err != nil {
		db.Close()
		return nil, err
	}
	if err = migrateStarted(db); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db}, nil
}
func (s *Store) Close() error { return s.db.Close() }

// migrateStarted adds a numeric time index while preserving existing session rows.
func migrateStarted(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec(`CREATE TABLE IF NOT EXISTS history_meta (id INTEGER PRIMARY KEY); INSERT INTO history_meta(id) VALUES(1) ON CONFLICT(id) DO UPDATE SET id=id`); err != nil {
		return err
	}
	rows, err := tx.Query(`PRAGMA table_info(sessions)`)
	if err != nil {
		return err
	}
	found := false
	for rows.Next() {
		var cid, notnull, pk int
		var name, typ string
		var dflt any
		if err = rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		if name == "started_ns" {
			found = true
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if !found {
		if _, err = tx.Exec(`ALTER TABLE sessions ADD COLUMN started_ns INTEGER`); err != nil {
			return err
		}
		rows, err = tx.Query(`SELECT id,data FROM sessions`)
		if err != nil {
			return err
		}
		type item struct {
			id    string
			start int64
		}
		var items []item
		for rows.Next() {
			var i item
			var raw []byte
			var v Session
			if err = rows.Scan(&i.id, &raw); err != nil {
				rows.Close()
				return err
			}
			if err = json.Unmarshal(raw, &v); err != nil {
				rows.Close()
				return err
			}
			i.start = v.Started.UnixNano()
			items = append(items, i)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, i := range items {
			if _, err = tx.Exec(`UPDATE sessions SET started_ns=? WHERE id=?`, i.start, i.id); err != nil {
				return err
			}
		}
	}
	if _, err = tx.Exec(`CREATE INDEX IF NOT EXISTS sessions_started ON sessions(started_ns); CREATE INDEX IF NOT EXISTS sessions_key ON sessions(json_extract(data,'$.key_id')); CREATE INDEX IF NOT EXISTS sessions_group ON sessions(json_extract(data,'$.group'))`); err != nil {
		return err
	}
	return tx.Commit()
}
func id(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		fmt.Fprintf(h, "%d:", len(p))
		h.Write([]byte(p))
	}
	return hex.EncodeToString(h.Sum(nil))
}
func (s *Store) Record(e Event) error {
	if e.Started.IsZero() {
		return errors.New("history: missing start time")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if e.KeyAlias != "" {
		if _, err = tx.Exec(`INSERT INTO keys(id,alias) VALUES(?,?) ON CONFLICT(id) DO NOTHING`, e.KeyID, e.KeyAlias); err != nil {
			return err
		}
	}
	aid := id(e.KeyID, e.Group, e.Model, fmt.Sprint(e.ChatID == ""))
	if _, err = tx.Exec(`INSERT INTO aggregates(id,anonymous,data) VALUES(?, ?, '{}') ON CONFLICT(id) DO UPDATE SET data=data`, aid, e.ChatID == ""); err != nil {
		return err
	}
	var raw []byte
	var agg Aggregate
	if err = tx.QueryRow(`SELECT data FROM aggregates WHERE id=?`, aid).Scan(&raw); err != nil {
		return err
	}
	if err = json.Unmarshal(raw, &agg); err != nil {
		return err
	}
	agg.KeyID = e.KeyID
	agg.Group = e.Group
	agg.Model = e.Model
	agg.Anonymous = e.ChatID == ""
	if agg.Usage == nil {
		agg.Usage = map[string]uint64{}
	}
	agg.Requests++
	missing := false
	for _, k := range []string{"input_tokens", "output_tokens"} {
		if _, ok := e.Usage[k]; !ok {
			missing = true
		}
	}
	if missing {
		agg.MissingUsage++
	}
	add(agg.Usage, e.Usage)
	raw, err = json.Marshal(agg)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(`UPDATE aggregates SET data=? WHERE id=?`, raw, aid); err != nil {
		return err
	}
	if e.ChatID == "" {
		return tx.Commit()
	}
	sid := id(e.KeyID, e.Group, e.ChatID)
	if _, err = tx.Exec(`INSERT INTO seen(id,key_id) VALUES(?,?) ON CONFLICT(id) DO NOTHING`, sid, e.KeyID); err != nil {
		return err
	}
	var v Session
	err = tx.QueryRow(`SELECT data FROM sessions WHERE id=?`, sid).Scan(&raw)
	isNew := errors.Is(err, sql.ErrNoRows)
	if err != nil && !isNew {
		return err
	}
	if !isNew {
		if err = json.Unmarshal(raw, &v); err != nil {
			return err
		}
	} else {
		v = Session{ID: sid, KeyID: e.KeyID, Group: e.Group, Started: e.Started, LastActivity: e.Started, Usage: map[string]uint64{}}
	}
	if isNew || e.Started.Before(v.Started) {
		v.Started = e.Started
		v.FirstInput = nil
		if n, ok := e.Usage["input_tokens"]; ok {
			n := n
			v.FirstInput = &n
		}
		v.Context = e.Context
	}
	if e.Started.After(v.LastActivity) {
		v.LastActivity = e.Started
	}
	if e.KeyAlias != "" {
		v.KeyAlias = e.KeyAlias
	}
	if e.Title != "" {
		v.Title = e.Title
		v.ExplicitTitle = true
	} else if !v.ExplicitTitle {
		v.Title = "Session " + v.Started.UTC().Format("2006-01-02 15:04 UTC") + " " + sid[:8]
	}
	found := false
	for _, m := range v.Models {
		if m == e.Model {
			found = true
		}
	}
	if !found && e.Model != "" {
		v.Models = append(v.Models, e.Model)
		sort.Strings(v.Models)
	}
	if v.ModelUsage == nil {
		v.ModelUsage = map[string]map[string]uint64{}
	}
	if v.ModelUsage[e.Model] == nil {
		v.ModelUsage[e.Model] = map[string]uint64{}
	}
	add(v.ModelUsage[e.Model], e.Usage)
	if v.ModelRequests == nil {
		v.ModelRequests = map[string]uint64{}
	}
	if v.ModelMissingUsage == nil {
		v.ModelMissingUsage = map[string]uint64{}
	}
	v.ModelRequests[e.Model]++
	if missing {
		v.ModelMissingUsage[e.Model]++
	}
	v.Requests++
	if missing {
		v.MissingUsage++
	}
	add(v.Usage, e.Usage)
	v.TotalTokens = v.Usage["input_tokens"] + v.Usage["output_tokens"]
	if _, ok := e.Usage["cached_input_tokens"]; ok {
		if _, inputOK := e.Usage["input_tokens"]; inputOK {
			v.CachedInputObserved++
		}
	}
	v.UsageComplete = v.MissingUsage == 0
	v.CachedInputShare = nil
	if input, ok := v.Usage["input_tokens"]; ok && input > 0 && v.CachedInputObserved == v.Requests {
		if cached, ok := v.Usage["cached_input_tokens"]; ok {
			share := float64(cached) / float64(input)
			v.CachedInputShare = &share
		}
	}
	raw, err = json.Marshal(v)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(`INSERT INTO sessions(id,last_activity,data,started_ns) VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET last_activity=excluded.last_activity,data=excluded.data,started_ns=excluded.started_ns`, sid, v.LastActivity.UnixNano(), raw, v.Started.UnixNano()); err != nil {
		return err
	}
	return tx.Commit()
}
func add(dst, src map[string]uint64) {
	for _, k := range []string{"input_tokens", "output_tokens", "cached_input_tokens", "reasoning_tokens"} {
		if n, ok := src[k]; ok {
			dst[k] += n
		}
	}
}
func (s *Store) Prune(before time.Time) error {
	_, err := s.db.Exec(`DELETE FROM sessions WHERE last_activity < ?`, before.UnixNano())
	return err
}
func (s *Store) Snapshot() (Snapshot, error) {
	var out Snapshot
	out.SessionsByKey = map[string]uint64{}
	out.Keys = map[string]string{}
	keyRows, err := s.db.Query(`SELECT id,alias FROM keys`)
	if err != nil {
		return out, err
	}
	for keyRows.Next() {
		var k, v string
		if err = keyRows.Scan(&k, &v); err != nil {
			keyRows.Close()
			return out, err
		}
		out.Keys[k] = v
	}
	err = keyRows.Err()
	keyRows.Close()
	if err != nil {
		return out, err
	}
	rows, err := s.db.Query(`SELECT key_id,COUNT(*) FROM seen GROUP BY key_id`)
	if err != nil {
		return out, err
	}
	for rows.Next() {
		var k string
		var n uint64
		if err = rows.Scan(&k, &n); err != nil {
			rows.Close()
			return out, err
		}
		out.SessionsByKey[k] = n
		out.SessionCount += n
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return out, err
	}
	rows, err = s.db.Query(`SELECT data FROM aggregates WHERE anonymous=1 ORDER BY id`)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		var a Aggregate
		if err = rows.Scan(&raw); err != nil {
			return out, err
		}
		if err = json.Unmarshal(raw, &a); err != nil {
			return out, err
		}
		out.Aggregates = append(out.Aggregates, a)
	}
	return out, rows.Err()
}
func (s *Store) Detail(id string) (*Session, error) {
	var raw []byte
	var v Session
	if err := s.db.QueryRow(`SELECT data FROM sessions WHERE id=?`, id).Scan(&raw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, err
	}
	return &v, nil
}

// sessionFilter builds only fixed SQL fragments; all user values remain parameters.
func sessionFilter(o ListOptions) (string, []any) {
	parts := []string{"1=1"}
	var args []any
	for _, v := range []struct{ value, expr string }{{o.KeyID, "json_extract(data,'$.key_id')"}, {o.Group, "json_extract(data,'$.group')"}} {
		if v.value != "" {
			parts = append(parts, v.expr+" = ?")
			args = append(args, v.value)
		}
	}
	if o.Model != "" {
		parts = append(parts, "EXISTS (SELECT 1 FROM json_each(sessions.data, '$.models') WHERE value = ?)")
		args = append(args, o.Model)
	}
	if !o.Since.IsZero() {
		parts = append(parts, "started_ns >= ?")
		args = append(args, o.Since.UnixNano())
	}
	if !o.Until.IsZero() {
		parts = append(parts, "started_ns < ?")
		args = append(args, o.Until.UnixNano())
	}
	return strings.Join(parts, " AND "), args
}
func (s *Store) List(o ListOptions) (Page, error) {
	p := Page{Sessions: []Session{}}
	where, args := sessionFilter(o)
	sortExpr := map[string]string{"started": "started_ns", "last_activity": "last_activity", "first_input": "coalesce(json_extract(data,'$.first_input'),0)", "total_tokens": "coalesce(json_extract(data,'$.total_tokens'),0)", "title": "json_extract(data,'$.title')", "key_id": "json_extract(data,'$.key_id')"}[o.Sort]
	if sortExpr == "" {
		sortExpr = "last_activity"
	}
	direction := " ASC"
	if o.Desc {
		direction = " DESC"
	}
	order := sortExpr + direction + ", id" + direction
	if o.Offset < 0 {
		o.Offset = 0
	}
	if o.Limit <= 0 {
		o.Limit = 50
	}
	if o.Limit > 500 {
		o.Limit = 500
	}
	if o.Search == "" {
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM sessions WHERE `+where, args...).Scan(&p.Total); err != nil {
			return p, err
		}
		params := append(append([]any{}, args...), o.Limit, o.Offset)
		rows, err := s.db.Query(`SELECT data FROM sessions WHERE `+where+` ORDER BY `+order+` LIMIT ? OFFSET ?`, params...)
		if err != nil {
			return p, err
		}
		defer rows.Close()
		for rows.Next() {
			var raw []byte
			var v Session
			if err = rows.Scan(&raw); err != nil {
				return p, err
			}
			if err = json.Unmarshal(raw, &v); err != nil {
				return p, err
			}
			p.Sessions = append(p.Sessions, v)
		}
		return p, rows.Err()
	}
	// Go's Unicode case folding matches the original search contract. Fetch only
	// ordered identifiers and titles when searching; load payloads for one page.
	rows, err := s.db.Query(`SELECT id,json_extract(data,'$.title') FROM sessions WHERE `+where+` ORDER BY `+order, args...)
	if err != nil {
		return p, err
	}
	var ids []string
	for rows.Next() {
		var id, title string
		if err = rows.Scan(&id, &title); err != nil {
			rows.Close()
			return p, err
		}
		if strings.Contains(strings.ToLower(title), strings.ToLower(o.Search)) {
			if p.Total >= o.Offset && len(ids) < o.Limit {
				ids = append(ids, id)
			}
			p.Total++
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return p, err
	}
	for _, id := range ids {
		v, err := s.Detail(id)
		if err != nil {
			return p, err
		}
		if v != nil {
			p.Sessions = append(p.Sessions, *v)
		}
	}
	return p, nil
}
func (s *Store) Summary(o SummaryOptions) (Summary, error) {
	where, args := sessionFilter(ListOptions{KeyID: o.KeyID, Group: o.Group, Model: o.Model, Since: o.Since, Until: o.Until})
	rows, err := s.db.Query(`SELECT json_extract(data,'$.key_id'),json_extract(data,'$.context') FROM sessions WHERE `+where, args...)
	var result Summary
	services := map[string][]int64{}
	mcps := map[string][]int64{}
	groups := map[string]*KeySummary{}
	uncertainGroups := map[string]*KeySummary{}
	uncertainServices := map[string][]int64{}
	uncertainMCP := map[string][]int64{}
	result.Keys = []KeySummary{}
	result.Uncertain = &Cohort{Keys: []KeySummary{}}
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var raw sql.NullString
		if err = rows.Scan(&key, &raw); err != nil {
			return result, err
		}
		var c *Context
		if raw.Valid && raw.String != "null" {
			if err = json.Unmarshal([]byte(raw.String), &c); err != nil {
				return result, err
			}
		}
		result.Sessions++
		if c != nil && (c.Partial || c.Base == nil || c.Developer == nil || c.Tools == nil) {
			result.Partial++
		}
		if c == nil || c.Start == "" || c.Start == "unknown" || c.Start == "uncertain" {
			result.UnknownStart++
			if c != nil && !c.Partial && c.Base != nil && c.Developer != nil && c.Tools != nil {
				sum := *c.Base + *c.Developer + *c.Tools
				g := uncertainGroups[key]
				if g == nil {
					g = &KeySummary{KeyID: key}
					uncertainGroups[key] = g
				}
				g.Diagnosed++
				result.Uncertain.Diagnosed++
				if sum >= 0 && uint64(sum) >= o.Threshold {
					g.Overloaded++
					result.Uncertain.Overloaded++
				}
				uncertainServices[key] = append(uncertainServices[key], sum)
				if c.MCP != nil {
					uncertainMCP[key] = append(uncertainMCP[key], *c.MCP)
				}
			}
			continue
		}
		if c.Start != "new" {
			result.Continuation++
			continue
		}
		if c.Partial || c.Base == nil || c.Developer == nil || c.Tools == nil {
			continue
		}
		result.Diagnosed++
		group := groups[key]
		if group == nil {
			group = &KeySummary{KeyID: key}
			groups[key] = group
		}
		group.Diagnosed++
		sum := *c.Base + *c.Developer + *c.Tools
		if sum >= 0 && uint64(sum) >= o.Threshold {
			result.Overloaded++
			group.Overloaded++
		}
		services[key] = append(services[key], sum)
		if c.MCP != nil {
			mcps[key] = append(mcps[key], *c.MCP)
		}
	}
	if err = rows.Err(); err != nil {
		return result, err
	}
	for key, group := range groups {
		group.MedianService = median(services[key])
		group.MedianMCP = median(mcps[key])
		result.Keys = append(result.Keys, *group)
	}
	sort.Slice(result.Keys, func(i, j int) bool { return result.Keys[i].KeyID < result.Keys[j].KeyID })
	for key, g := range uncertainGroups {
		g.MedianService = median(uncertainServices[key])
		g.MedianMCP = median(uncertainMCP[key])
		result.Uncertain.Keys = append(result.Uncertain.Keys, *g)
	}
	sort.Slice(result.Uncertain.Keys, func(i, j int) bool { return result.Uncertain.Keys[i].KeyID < result.Uncertain.Keys[j].KeyID })
	return result, nil
}
func median(values []int64) *float64 {
	if len(values) == 0 {
		return nil
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	n := len(values)
	v := float64(values[n/2])
	if n%2 == 0 {
		v = (float64(values[n/2-1]) + v) / 2
	}
	return &v
}
