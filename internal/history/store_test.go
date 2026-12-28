package history

import (
	"os"
	"path/filepath"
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
	info, err := os.Stat(filepath.Join(dir, "usage-sessions.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("permissions: %v", info.Mode())
	}
}
