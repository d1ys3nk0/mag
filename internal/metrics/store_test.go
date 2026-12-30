package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestTotalsSurviveRestartAndRotation(t *testing.T) {
	dir := t.TempDir()
	key := Identity{KeyID: "old", Alias: "same", Owner: "owner"}
	for _, id := range []string{"old", "replacement"} {
		store, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		key.KeyID = id
		if err := store.Record(Event{Identity: key, Model: "gpt-test", Transport: "http", Outcome: "success", Usage: map[string]uint64{"input": 5}}); err != nil {
			t.Fatal(err)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	}
	store, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Record(Event{Identity: Identity{KeyID: "different", Alias: "same", Owner: "another"}, Model: "gpt-test", Transport: "http", Outcome: "success", Usage: map[string]uint64{"input": 11}}); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	store.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, expected := range []string{
		`mag_owner_tokens_total{identity="direct",model="gpt-test",outcome="success",owner_id="another",token_kind="input",transport="http"} 11`,
		"mag_owner_requests_total{identity=\"direct\",model=\"gpt-test\",outcome=\"success\",owner_id=\"owner\",transport=\"http\"} 2",
		"mag_owner_tokens_total{identity=\"direct\",model=\"gpt-test\",outcome=\"success\",owner_id=\"owner\",token_kind=\"input\",transport=\"http\"} 10",
	} {
		if !strings.Contains(w.Body.String(), expected) {
			t.Errorf("missing %s in %s", expected, w.Body.String())
		}
	}
}

func TestSubscriptionTotalsSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []Event{
		{Identity: Identity{KeyID: "one"}, Group: "team", Subscription: "primary", Usage: map[string]uint64{"input": 5}},
		{Identity: Identity{KeyID: "two"}, Group: "team", Subscription: "primary"},
		{Identity: Identity{KeyID: "one"}, Group: "team", Subscription: "primary", Connection: true},
	} {
		if err := s.Record(e); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{`mag_subscription_requests_total{group="team",subscription="primary"} 2`, `mag_subscription_tokens_total{group="team",subscription="primary",token_kind="input"} 5`} {
		if !strings.Contains(w.Body.String(), want) {
			t.Errorf("missing %s in %s", want, w.Body.String())
		}
	}
}

func TestCompletedMeasurementGaugesChangeAfterLateReconciliation(t *testing.T) {
	row := CompletedUsage{
		Group: "apps", Service: "mineru", Owner: "owner", KeyID: "key", Outcome: "success",
		Units: map[string]float64{"documents": 1}, Missing: map[string]float64{"pages": 1}, Count: 1,
	}
	var before strings.Builder
	WriteCompletedUsage(&before, []CompletedUsage{row})
	for _, want := range []string{
		"# TYPE mag_key_completed_consumption_unknown gauge",
		"# TYPE mag_owner_completed_consumption_unknown gauge",
		`mag_owner_completed_consumption_unknown{group="apps",outcome="success",owner_id="owner",service="mineru",unit="pages"} 1`,
	} {
		if !strings.Contains(before.String(), want) {
			t.Errorf("missing sample or type %s", want)
		}
	}
	row.Units["pages"] = 100
	delete(row.Missing, "pages")
	var after strings.Builder
	WriteCompletedUsage(&after, []CompletedUsage{row})
	for _, want := range []string{
		`mag_owner_completed_jobs_total{group="apps",outcome="success",owner_id="owner",service="mineru"} 1`,
		`mag_owner_completed_consumption_total{group="apps",outcome="success",owner_id="owner",service="mineru",unit="pages"} 100`,
	} {
		if !strings.Contains(after.String(), want) {
			t.Errorf("missing sample %s", want)
		}
	}
	if strings.Contains(after.String(), "_completed_consumption_unknown{") || strings.Contains(after.String(), "_completed_consumption_unknown_total") {
		t.Errorf("resolved gap retained in scrape: %s", after.String())
	}
}
