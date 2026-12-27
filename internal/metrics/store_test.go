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
