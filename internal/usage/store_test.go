package usage_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/state"
	"github.com/d1ys3nk0/mag/internal/usage"
)

func TestConcurrentAdmissionAcrossStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			dsn := ""
			if backend == "postgres" {
				dsn = os.Getenv("MAG_TEST_DATABASE_URL")
				if dsn == "" {
					t.Skip("set MAG_TEST_DATABASE_URL to use a disposable PostgreSQL database")
				}
			}
			t.Setenv("MAG_DATABASE_URL", dsn)
			ctx := context.Background()
			root := t.TempDir()
			first := openUsage(t, ctx, root)
			second := openUsage(t, ctx, root)
			subject := usage.Subject{UserID: usage.NewID(), KeyID: usage.NewID(), BudgetID: usage.NewID()}
			if _, err := first.Set(ctx, usage.Limit{UserID: subject.UserID, Unit: "concurrent_jobs", Maximum: 1}); err != nil {
				t.Fatal(err)
			}
			var group sync.WaitGroup
			results := make(chan error, 2)
			for _, store := range []*usage.Store{first, second} {
				group.Go(func() {
					results <- store.Reserve(ctx, usage.Request{ID: usage.NewID(), Subject: subject, Service: "mineru", Started: time.Now()})
				})
			}
			group.Wait()
			close(results)
			accepted, denied := 0, 0
			for err := range results {
				var exceeded *usage.Exceeded
				switch {
				case err == nil:
					accepted++
				case errors.As(err, &exceeded):
					denied++
				default:
					t.Fatal(err)
				}
			}
			if accepted != 1 || denied != 1 {
				t.Fatalf("got %d accepted and %d denied", accepted, denied)
			}
		})
	}
}

func openUsage(t *testing.T, ctx context.Context, root string) *usage.Store {
	t.Helper()
	db, err := state.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store, err := usage.Open(ctx, db, config.DefaultUsageConfig())
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestLimitsUseCommittedUsageAndPreserveRotationAttribution(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			dsn := ""
			if backend == "postgres" {
				dsn = os.Getenv("MAG_TEST_DATABASE_URL")
				if dsn == "" {
					t.Skip("set MAG_TEST_DATABASE_URL to use a disposable PostgreSQL database")
				}
			}
			t.Setenv("MAG_DATABASE_URL", dsn)
			ctx := t.Context()
			root := t.TempDir()
			first := openUsage(t, ctx, root)
			second := openUsage(t, ctx, root)
			subject := usage.Subject{UserID: usage.NewID(), KeyID: usage.NewID(), BudgetID: usage.NewID()}
			now := time.Now()
			request := usage.Request{ID: usage.NewID(), Subject: subject, Model: "gpt-5.4", Started: now, Units: []string{"output"}}
			policy := usage.Limit{BudgetID: subject.BudgetID, Model: "gpt-5.4", Unit: "output", Period: "lifetime", Maximum: 8}
			if _, err := first.Set(ctx, policy); err != nil {
				t.Fatal(err)
			}
			if err := first.Check(ctx, request); err != nil {
				t.Fatal(err)
			}
			if err := first.Record(ctx, request, usage.Measurement{Revision: 1, Outcome: "success",
				Units: map[string]float64{"output": 5, "cached_input": 0}, Gaps: []string{"reasoning"}}); err != nil {
				t.Fatal(err)
			}
			if err := first.Check(ctx, request); err != nil {
				t.Fatal(err)
			}
			if err := first.Record(ctx, request, usage.Measurement{Revision: 2, Outcome: "success",
				Units: map[string]float64{"output": 8, "reasoning": 3}, Gaps: []string{}}); err != nil {
				t.Fatal(err)
			}
			if err := first.Record(ctx, request, usage.Measurement{Revision: 1, Outcome: "error", Units: map[string]float64{"output": 100}}); err != nil {
				t.Fatal(err)
			}
			rotated := request
			rotated.Subject.KeyID = usage.NewID()
			for _, replica := range []*usage.Store{first, second} {
				var exceeded *usage.Exceeded
				if err := replica.Check(ctx, rotated); !errors.As(err, &exceeded) || exceeded.Used != 8 {
					t.Fatalf("expected rotation to exhaust limit at 8, got %v", err)
				}
			}
			report, err := second.Report(ctx, rotated.Subject, "lifetime", now, nil)
			if err != nil {
				t.Fatal(err)
			}
			if report.Usage.Requests != 0 || report.RotationUsage.Requests != 1 || report.RotationUsage.Outcomes["success"] != 1 ||
				report.RotationUsage.Units["reasoning"] != 3 || len(report.RotationUsage.Gaps) != 0 {
				t.Fatalf("unexpected report: credential=%+v rotation=%+v", report.Usage, report.RotationUsage)
			}
			if value, ok := report.RotationUsage.Units["cached_input"]; !ok || value != 0 {
				t.Fatalf("reported zero was lost: %+v", report.RotationUsage.Units)
			}
		})
	}
}

func TestCalendarBounds(t *testing.T) {
	boston, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	first := time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC)
	last := first.Add(time.Hour)
	early, earlyEnd := usage.PeriodBounds(first, boston, "hourly")
	late, lateEnd := usage.PeriodBounds(last, boston, "hourly")
	if !earlyEnd.Equal(late) || late.Sub(early) != time.Hour || lateEnd.Sub(late) != time.Hour {
		t.Fatalf("repeated local hour should occupy two distinct budgets: %v %v %v %v", early, earlyEnd, late, lateEnd)
	}
	spring := time.Date(2026, 3, 8, 12, 0, 0, 0, boston)
	start, end := usage.PeriodBounds(spring, boston, "daily")
	if end.Sub(start) != 23*time.Hour {
		t.Fatalf("spring-forward day lasted %v", end.Sub(start))
	}
	monday, next := usage.PeriodBounds(spring, boston, "weekly")
	if monday.Weekday() != time.Monday || next.Weekday() != time.Monday || next.Sub(monday) != 167*time.Hour {
		t.Fatalf("incorrect local week: %v through %v", monday, next)
	}
	saoPaulo, err := time.LoadLocation("America/Sao_Paulo")
	if err != nil {
		t.Fatal(err)
	}
	skipped := time.Date(2018, 11, 4, 12, 0, 0, 0, saoPaulo)
	start, end = usage.PeriodBounds(skipped, saoPaulo, "daily")
	if start.Day() != 4 || start.Hour() != 1 || end.Sub(start) != 23*time.Hour {
		t.Fatalf("skipped midnight: %v through %v", start, end)
	}
}

func TestReleasedAndExpiredSlotsStayReleased(t *testing.T) {
	t.Setenv("MAG_DATABASE_URL", "")
	ctx := t.Context()
	db, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	cfg := config.DefaultUsageConfig()
	cfg.UncertainJobTimeout = time.Millisecond
	s, err := usage.Open(ctx, db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	subject := usage.Subject{UserID: usage.NewID(), KeyID: usage.NewID(), BudgetID: usage.NewID()}
	if _, err := s.Set(ctx, usage.Limit{BudgetID: subject.BudgetID, Unit: "concurrent_jobs", Maximum: 1}); err != nil {
		t.Fatal(err)
	}
	for i, status := range []string{"released", "terminal", "uncertain"} {
		request := usage.Request{ID: usage.NewID(), Subject: subject, Service: "mineru", Started: time.Now()}
		if err := s.Reserve(ctx, request); err != nil {
			t.Fatalf("reservation %d: %v", i, err)
		}
		if err := s.UpdateJob(ctx, request.ID, status); err != nil {
			t.Fatal(err)
		}
		if status == "uncertain" {
			time.Sleep(2 * cfg.UncertainJobTimeout)
		}
		if err := s.UpdateJob(ctx, request.ID, "running"); err != nil {
			t.Fatal(err)
		}
		balances, err := s.Balances(ctx, subject, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if len(balances) != 1 || balances[0].Used != 0 {
			t.Fatalf("stale confirmation reactivated %s reservation: %+v", status, balances)
		}
	}
}

func TestCacheExpiresAndFailsClosed(t *testing.T) {
	t.Setenv("MAG_DATABASE_URL", "")
	ctx := t.Context()
	db, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultUsageConfig()
	cfg.CacheTTL = time.Millisecond
	s, err := usage.Open(ctx, db, cfg)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	r := usage.Request{Subject: usage.Subject{UserID: "u", BudgetID: "b"}, Model: "gpt-5.4"}
	if err := s.Check(ctx, r); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * cfg.CacheTTL)
	if err := s.Check(ctx, r); err == nil {
		t.Fatal("admitted a request without refreshing expired policy")
	}
}
