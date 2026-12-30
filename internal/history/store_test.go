package history

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestSessionOutOfOrderAndRetention(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	later := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	if err := s.Record(Event{KeyID: "key", Group: "g", ChatID: "chat", Model: "b", Started: later, Usage: map[string]uint64{"input_tokens": 20, "output_tokens": 3}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Record(Event{KeyID: "key", Group: "g", ChatID: "chat", Title: "named", Model: "a", Started: later.Add(-time.Hour), Usage: map[string]uint64{"input_tokens": 10}}); err != nil {
		t.Fatal(err)
	}
	p, err := s.List(ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if p.Total != 1 || len(p.Sessions) != 1 {
		t.Fatalf("page: %+v", p)
	}
	got := p.Sessions[0]
	if got.Title != "named" || got.FirstInput == nil || *got.FirstInput != 10 || got.Requests != 2 || got.MissingUsage != 1 || len(got.Models) != 2 {
		t.Fatalf("session: %+v", got)
	}
	if err := s.Prune(later.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap.SessionCount != 1 {
		t.Fatalf("snapshot: %+v", snap)
	}
}

func TestAnonymousAndSummary(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	base, dev, tools, mcp := int64(100), int64(20), int64(30), int64(10)
	now := time.Now().UTC()
	events := []Event{
		{KeyID: "k", KeyAlias: "client", Group: "g", ChatID: "c", Title: "title", Model: "a", Started: now, Usage: map[string]uint64{"input_tokens": 50, "output_tokens": 10}, Context: &Context{Base: &base, Developer: &dev, Tools: &tools, MCP: &mcp, Start: "new"}},
		{KeyID: "k", Group: "g", ChatID: "c", Model: "b", Started: now.Add(time.Minute), Usage: map[string]uint64{"input_tokens": 15}},
		{KeyID: "k", Group: "g", Model: "a", Started: now, Usage: map[string]uint64{"output_tokens": 3}},
	}
	for _, e := range events {
		if err := s.Record(e); err != nil {
			t.Fatal(err)
		}
	}
	page, err := s.List(ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	v := page.Sessions[0]
	if v.Title != "title" || v.ModelUsage["b"]["input_tokens"] != 15 {
		t.Fatalf("session: %+v", v)
	}
	summary, err := s.Summary(SummaryOptions{Threshold: 150})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Diagnosed != 1 || summary.Overloaded != 1 || len(summary.Keys) != 1 || *summary.Keys[0].MedianService != 150 || *summary.Keys[0].MedianMCP != 10 {
		t.Fatalf("summary: %+v", summary)
	}
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap.Keys["k"] != "client" || len(snap.Aggregates) != 1 || !snap.Aggregates[0].Anonymous {
		t.Fatalf("snapshot: %+v", snap)
	}
}

func TestUncertainCohortAndKnownUsage(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	base, dev, tools := int64(10), int64(20), int64(30)
	now := time.Now().UTC()
	err = s.Record(Event{KeyID: "k", Group: "g", ChatID: "c", Model: "m", Started: now, Usage: map[string]uint64{"input_tokens": 100, "output_tokens": 20, "cached_input_tokens": 25}, Context: &Context{Base: &base, Developer: &dev, Tools: &tools, Start: "uncertain"}})
	if err != nil {
		t.Fatal(err)
	}
	page, err := s.List(ListOptions{Since: now.Add(-time.Second), Until: now.Add(time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	v := page.Sessions[0]
	if v.TotalTokens != 120 || !v.UsageComplete || v.CachedInputShare == nil || *v.CachedInputShare != .25 || v.ModelRequests["m"] != 1 {
		t.Fatalf("session: %+v", v)
	}
	sum, err := s.Summary(SummaryOptions{Threshold: 60})
	if err != nil {
		t.Fatal(err)
	}
	if sum.UnknownStart != 1 || sum.Diagnosed != 0 || sum.Uncertain.Diagnosed != 1 || sum.Uncertain.Overloaded != 1 {
		t.Fatalf("summary: %+v", sum)
	}
	info, err := os.Stat(filepath.Join(dir, "mag.db"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("permissions: %v", info.Mode())
	}
}

func TestSummaryCountsPartialAcrossStartCohorts(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i, c := range []*Context{{Start: "uncertain", Partial: true}, {Start: "continuation", Partial: true}, nil} {
		if err := s.Record(Event{KeyID: "k", Group: "g", ChatID: fmt.Sprint(i), Model: "m", Started: time.Now(), Context: c}); err != nil {
			t.Fatal(err)
		}
	}
	sum, err := s.Summary(SummaryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Partial != 2 || sum.UnknownStart != 2 || sum.Continuation != 1 {
		t.Fatalf("summary: %+v", sum)
	}
	data, err := json.Marshal(sum)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(data, []byte(`"keys":[]`)) != 2 {
		t.Fatalf("empty keys: %s", data)
	}
}

func TestListFiltersSortsAndPages(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i, title := range []string{"Альфа", "Бета", "гамма"} {
		if err := s.Record(Event{KeyID: "k", Group: "g", ChatID: fmt.Sprint(i), Title: title, Model: "m", Started: start.Add(time.Duration(i) * time.Second), Usage: map[string]uint64{"input_tokens": uint64(10 + i), "output_tokens": 2}}); err != nil {
			t.Fatal(err)
		}
	}
	p, err := s.List(ListOptions{KeyID: "k", Group: "g", Model: "m", Since: start.Add(time.Second), Sort: "started", Desc: true, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if p.Total != 2 || len(p.Sessions) != 1 || p.Sessions[0].Title != "гамма" {
		t.Fatalf("page: %+v", p)
	}
	p, err = s.List(ListOptions{Search: "АЛЬФ", Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if p.Total != 1 || p.Sessions[0].Title != "Альфа" {
		t.Fatalf("unicode search: %+v", p)
	}
}

func TestCacheShareRequiresAllRequestsToReportCachedInput(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i, usage := range []map[string]uint64{{"input_tokens": 100, "output_tokens": 2, "cached_input_tokens": 50}, {"input_tokens": 100, "output_tokens": 2}} {
		if err := s.Record(Event{KeyID: "k", Group: "g", ChatID: "c", Model: "m", Started: time.Now().Add(time.Duration(i) * time.Second), Usage: usage}); err != nil {
			t.Fatal(err)
		}
	}
	p, err := s.List(ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if p.Sessions[0].CachedInputShare != nil {
		t.Fatalf("incomplete cached input share: %+v", p.Sessions[0])
	}
}

func TestConcurrentHistory(t *testing.T) {
	for _, backend := range []string{"SQLite", "PostgreSQL"} {
		t.Run(backend, func(t *testing.T) {
			dsn := ""
			if backend == "PostgreSQL" {
				dsn = os.Getenv("MAG_TEST_DATABASE_URL")
				if dsn == "" {
					t.Skip("set MAG_TEST_DATABASE_URL to use a disposable PostgreSQL database")
				}
			}
			t.Setenv("MAG_DATABASE_URL", dsn)
			dir := t.TempDir()
			stores := make([]*Store, 2)
			for i := range stores {
				s, err := Open(dir)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { s.Close() })
				stores[i] = s
			}
			start := time.Now()
			key := dir
			var writers sync.WaitGroup
			for i := range 32 {
				writers.Go(func() {
					model := "first"
					if i%2 == 1 {
						model = "second"
					}
					if err := stores[i%len(stores)].Record(Event{KeyID: key, Group: "group", ChatID: "chat", Model: model, Started: start, Usage: map[string]uint64{"input_tokens": 2, "output_tokens": 1}}); err != nil {
						t.Error(err)
					}
				})
			}
			writers.Wait()
			page, err := stores[1].List(ListOptions{KeyID: key, Group: "group", Model: "first", Since: start.Add(-time.Second), Sort: "total_tokens", Search: "session"})
			if err != nil || page.Total != 1 || len(page.Sessions) != 1 {
				t.Fatalf("shared history page: %+v, %v", page, err)
			}
			session := page.Sessions[0]
			if session.Requests != 32 || session.TotalTokens != 96 || session.ModelRequests["first"] != 16 || session.ModelRequests["second"] != 16 {
				t.Fatalf("incorrect shared history totals: %+v", session)
			}
			snapshot, err := stores[0].Snapshot()
			if err != nil || snapshot.SessionsByKey[key] != 1 {
				t.Fatalf("shared lifetime session count: %d, %v", snapshot.SessionsByKey[key], err)
			}
		})
	}
}
