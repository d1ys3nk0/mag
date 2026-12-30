package cli_test

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/state"
	"github.com/d1ys3nk0/mag/internal/usage"
)

func TestLimitsAndUsageInspection(t *testing.T) {
	t.Setenv("MAG_DATABASE_URL", "")
	run, registry := identityCLI(t)
	if _, err := run("users", "create", "--name", "alice"); err != nil {
		t.Fatal(err)
	}
	raw, err := run("keys", "create", "--name", "client", "--user", "alice")
	var key struct {
		ID     string `json:"id"`
		Secret string `json:"secret"`
	}
	if err != nil || json.Unmarshal(raw, &key) != nil {
		t.Fatalf("create key: %v", err)
	}
	original, err := registry.Key(key.ID)
	if err != nil {
		t.Fatal(err)
	}
	raw, err = run("limits", "set", "--key", key.ID, "--model", "model-a", "--unit", "input", "--period", "lifetime", "--limit", "10", "--json")
	var limit usage.Limit
	if err != nil || json.Unmarshal(raw, &limit) != nil || limit.ID == "" {
		t.Fatalf("set limit: %v, %s", err, raw)
	}
	db, err := state.Open(os.Getenv("MAG_HOME"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := usage.Open(t.Context(), db, config.DefaultUsageConfig())
	if err != nil {
		t.Fatal(err)
	}
	subject := usage.Subject{UserID: original.UserID(), KeyID: key.ID, BudgetID: original.BudgetID()}
	if err := store.Record(t.Context(), usage.Request{ID: usage.NewID(), Subject: subject, Model: "model-a", Started: time.Now()}, usage.Measurement{Outcome: "success", Units: map[string]float64{"input": 4, "cached_input": 0}, Gaps: []string{"reasoning"}}); err != nil {
		t.Fatal(err)
	}
	raw, err = run("keys", "rotate", key.ID)
	var rotated struct {
		ID     string `json:"id"`
		Secret string `json:"secret"`
	}
	if err != nil || json.Unmarshal(raw, &rotated) != nil {
		t.Fatalf("rotate: %v", err)
	}
	for _, args := range [][]string{{"limits", "list", "--key", rotated.ID}, {"limits", "list", "--key", rotated.ID, "--json"}, {"keys", "info", rotated.ID, "--period", "lifetime"}, {"keys", "info", rotated.ID, "--period", "lifetime", "--json"}, {"users", "info", "alice", "--period", "lifetime"}, {"users", "info", "alice", "--period", "lifetime", "--json"}} {
		raw, err := run(args...)
		if err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		if !bytes.Contains(raw, []byte("4")) || bytes.Contains(raw, []byte(key.Secret)) || bytes.Contains(raw, []byte(rotated.Secret)) {
			t.Fatalf("%v missing usage or exposed a secret", args)
		}
		if args[len(args)-1] == "--json" && !json.Valid(raw) {
			t.Fatalf("%v: invalid JSON", args)
		}
	}
	if _, err := run("limits", "remove", limit.ID); err != nil {
		t.Fatal(err)
	}
	raw, err = run("limits", "list", "--key", rotated.ID, "--json")
	if err != nil || bytes.Contains(raw, []byte(limit.ID)) {
		t.Fatalf("removed limit remains: %v", err)
	}
}
