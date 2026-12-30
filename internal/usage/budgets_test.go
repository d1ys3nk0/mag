package usage_test

import (
	"errors"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/state"
	"github.com/d1ys3nk0/mag/internal/usage"
)

func TestOverlappingBudgetsAndRemovedPolicyRetainConsumption(t *testing.T) {
	t.Setenv("MAG_DATABASE_URL", "")
	ctx := t.Context()
	s := openUsage(t, ctx, t.TempDir())
	subject := usage.Subject{UserID: usage.NewID(), KeyID: usage.NewID(), BudgetID: usage.NewID()}
	r := usage.Request{ID: usage.NewID(), Subject: subject, Model: "model-a", Started: time.Now()}
	units := []string{"total", "total_uncached", "input", "input_uncached", "output", "texts", "audio_seconds", "documents", "pages", "jobs", "generated_seconds", "requests", "input_bytes", "output_bytes", "total_bytes"}
	for _, unit := range units {
		t.Run(unit, func(t *testing.T) {
			global, err := s.Set(ctx, usage.Limit{UserID: subject.UserID, Unit: unit, Period: "lifetime", Maximum: 2})
			if err != nil {
				t.Fatal(err)
			}
			scoped, err := s.Set(ctx, usage.Limit{BudgetID: subject.BudgetID, Model: "model-a", Unit: unit, Period: "lifetime", Maximum: 2})
			if err != nil {
				t.Fatal(err)
			}
			request := r
			request.ID = usage.NewID()
			request.Units = []string{unit}
			if err := s.Record(ctx, request, usage.Measurement{Units: map[string]float64{unit: 2}}); err != nil {
				t.Fatal(err)
			}
			var exceeded *usage.Exceeded
			if err := s.Check(ctx, request); !errors.As(err, &exceeded) || len(exceeded.Limits) != 2 {
				t.Fatalf("both budgets should deny: %v", err)
			}
			other := request
			other.Model = "model-b"
			other.Subject.UserID = usage.NewID()
			other.Subject.BudgetID = usage.NewID()
			if err := s.Check(ctx, other); err != nil {
				t.Fatalf("unrelated scope denied: %v", err)
			}
			if err := s.Remove(ctx, global.ID); err != nil {
				t.Fatal(err)
			}
			if err := s.Remove(ctx, scoped.ID); err != nil {
				t.Fatal(err)
			}
			if err := s.Check(ctx, request); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Set(ctx, global); err != nil {
				t.Fatal(err)
			}
			if err := s.Check(ctx, request); !errors.As(err, &exceeded) || exceeded.Used != 2 {
				t.Fatalf("recreated policy lost usage: %v", err)
			}
		})
	}
}

func TestReplicaRefreshAndLocalConsumption(t *testing.T) {
	t.Setenv("MAG_DATABASE_URL", "")
	ctx := t.Context()
	root := t.TempDir()
	db1, err := state.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	db2, err := state.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cfg := config.DefaultUsageConfig()
	cfg.CacheTTL = 30 * time.Millisecond
	a, err := usage.Open(ctx, db1, cfg)
	if err != nil {
		t.Fatal(err)
	}
	b, err := usage.Open(ctx, db2, cfg)
	if err != nil {
		t.Fatal(err)
	}
	subject := usage.Subject{UserID: usage.NewID(), KeyID: usage.NewID(), BudgetID: usage.NewID()}
	r := usage.Request{ID: usage.NewID(), Subject: subject, Started: time.Now(), Units: []string{"input"}}
	if _, err := a.Set(ctx, usage.Limit{UserID: subject.UserID, Unit: "input", Period: "lifetime", Maximum: 3}); err != nil {
		t.Fatal(err)
	}
	if err := a.Check(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := b.Check(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := a.Record(ctx, r, usage.Measurement{Units: map[string]float64{"input": 3}}); err != nil {
		t.Fatal(err)
	}
	var exceeded *usage.Exceeded
	if err := a.Check(ctx, r); !errors.As(err, &exceeded) {
		t.Fatalf("local use not immediate: %v", err)
	}
	time.Sleep(2 * cfg.CacheTTL)
	if err := b.Check(ctx, r); !errors.As(err, &exceeded) || exceeded.Used != 3 {
		t.Fatalf("replica did not refresh: %v", err)
	}
}
