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
type state struct {
	Sessions map[string]Session `json:"sessions"`
	Seen     map[string]bool    `json:"seen"`
	Snapshot Snapshot           `json:"snapshot"`
}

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
	if _, err = db.Exec(`PRAGMA busy_timeout=5000; CREATE TABLE IF NOT EXISTS sessions (id TEXT PRIMARY KEY, last_activity INTEGER NOT NULL, data BLOB NOT NULL); CREATE INDEX IF NOT EXISTS sessions_activity ON sessions(last_activity); CREATE TABLE IF NOT EXISTS seen (id TEXT PRIMARY KEY, key_id TEXT NOT NULL); CREATE TABLE IF NOT EXISTS aggregates (id TEXT PRIMARY KEY, anonymous INTEGER NOT NULL, data BLOB NOT NULL); CREATE INDEX IF NOT EXISTS aggregates_anonymous ON aggregates(anonymous); CREATE TABLE IF NOT EXISTS keys (id TEXT PRIMARY KEY, alias TEXT NOT NULL)`); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db}, nil
}
func (s *Store) Close() error { return s.db.Close() }
func (s *Store) read() (state, error) {
	st := state{Sessions: map[string]Session{}}
	rows, err := s.db.Query(`SELECT id,data FROM sessions`)
	if err != nil {
		return st, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var raw []byte
		var v Session
		if err = rows.Scan(&id, &raw); err != nil {
			return st, err
		}
		if err = json.Unmarshal(raw, &v); err != nil {
			return st, err
		}
		st.Sessions[id] = v
	}
	return st, rows.Err()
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
	v.UsageComplete = v.MissingUsage == 0
	v.CachedInputShare = nil
	if input, ok := v.Usage["input_tokens"]; ok && input > 0 {
		if cached, ok := v.Usage["cached_input_tokens"]; ok {
			share := float64(cached) / float64(input)
			v.CachedInputShare = &share
		}
	}
	raw, err = json.Marshal(v)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(`INSERT INTO sessions(id,last_activity,data) VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET last_activity=excluded.last_activity,data=excluded.data`, sid, v.LastActivity.UnixNano(), raw); err != nil {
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
func match(v Session, o ListOptions) bool {
	if o.KeyID != "" && v.KeyID != o.KeyID || o.Group != "" && v.Group != o.Group || !o.Since.IsZero() && v.Started.Before(o.Since) || !o.Until.IsZero() && !v.Started.Before(o.Until) {
		return false
	}
	if o.Search != "" && !strings.Contains(strings.ToLower(v.Title), strings.ToLower(o.Search)) {
		return false
	}
	if o.Model != "" {
		for _, m := range v.Models {
			if m == o.Model {
				return true
			}
		}
		return false
	}
	return true
}
func (s *Store) List(o ListOptions) (Page, error) {
	st, err := s.read()
	p := Page{Sessions: []Session{}}
	if err != nil {
		return p, err
	}
	for _, v := range st.Sessions {
		if match(v, o) {
			p.Sessions = append(p.Sessions, v)
		}
	}
	sort.Slice(p.Sessions, func(i, j int) bool {
		a, b := p.Sessions[i], p.Sessions[j]
		var c int
		switch o.Sort {
		case "started":
			c = a.Started.Compare(b.Started)
		case "title":
			c = strings.Compare(a.Title, b.Title)
		case "key_id":
			c = strings.Compare(a.KeyID, b.KeyID)
		case "first_input":
			var x, y uint64
			if a.FirstInput != nil {
				x = *a.FirstInput
			}
			if b.FirstInput != nil {
				y = *b.FirstInput
			}
			if x < y {
				c = -1
			} else if x > y {
				c = 1
			}
		case "total_tokens":
			x, y := a.Usage["input_tokens"]+a.Usage["output_tokens"], b.Usage["input_tokens"]+b.Usage["output_tokens"]
			if x < y {
				c = -1
			} else if x > y {
				c = 1
			}
		default:
			c = a.LastActivity.Compare(b.LastActivity)
		}
		if c == 0 {
			c = strings.Compare(a.ID, b.ID)
		}
		if o.Desc {
			return c > 0
		}
		return c < 0
	})
	p.Total = len(p.Sessions)
	if o.Offset < 0 {
		o.Offset = 0
	}
	if o.Offset > p.Total {
		o.Offset = p.Total
	}
	if o.Limit <= 0 {
		o.Limit = 50
	}
	if o.Limit > 500 {
		o.Limit = 500
	}
	end := o.Offset + o.Limit
	if end > p.Total {
		end = p.Total
	}
	p.Sessions = p.Sessions[o.Offset:end]
	return p, nil
}
func (s *Store) Summary(o SummaryOptions) (Summary, error) {
	st, err := s.read()
	var result Summary
	services := map[string][]int64{}
	mcps := map[string][]int64{}
	groups := map[string]*KeySummary{}
	uncertainGroups := map[string]*KeySummary{}
	uncertainServices := map[string][]int64{}
	uncertainMCP := map[string][]int64{}
	result.Uncertain = &Cohort{}
	if err != nil {
		return result, err
	}
	for _, v := range st.Sessions {
		if !match(v, ListOptions{KeyID: o.KeyID, Group: o.Group, Model: o.Model, Since: o.Since, Until: o.Until}) {
			continue
		}
		result.Sessions++
		c := v.Context
		if c == nil || c.Start == "" || c.Start == "unknown" || c.Start == "uncertain" {
			result.UnknownStart++
			if c != nil && !c.Partial && c.Base != nil && c.Developer != nil && c.Tools != nil {
				sum := *c.Base + *c.Developer + *c.Tools
				g := uncertainGroups[v.KeyID]
				if g == nil {
					g = &KeySummary{KeyID: v.KeyID}
					uncertainGroups[v.KeyID] = g
				}
				g.Diagnosed++
				result.Uncertain.Diagnosed++
				if sum >= 0 && uint64(sum) >= o.Threshold {
					g.Overloaded++
					result.Uncertain.Overloaded++
				}
				uncertainServices[v.KeyID] = append(uncertainServices[v.KeyID], sum)
				if c.MCP != nil {
					uncertainMCP[v.KeyID] = append(uncertainMCP[v.KeyID], *c.MCP)
				}
			}
			continue
		}
		if c.Start != "new" {
			result.Continuation++
			continue
		}
		if c.Partial || c.Base == nil || c.Developer == nil || c.Tools == nil {
			result.Partial++
			continue
		}
		result.Diagnosed++
		group := groups[v.KeyID]
		if group == nil {
			group = &KeySummary{KeyID: v.KeyID}
			groups[v.KeyID] = group
		}
		group.Diagnosed++
		sum := *c.Base + *c.Developer + *c.Tools
		if sum >= 0 && uint64(sum) >= o.Threshold {
			result.Overloaded++
			group.Overloaded++
		}
		services[v.KeyID] = append(services[v.KeyID], sum)
		if c.MCP != nil {
			mcps[v.KeyID] = append(mcps[v.KeyID], *c.MCP)
		}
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
