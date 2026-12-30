package service_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/service"
	"github.com/d1ys3nk0/mag/internal/state"
	"github.com/d1ys3nk0/mag/internal/usage"
)

func TestAsyncUsageFollowsOriginalSubmissionAndReleasesCapacity(t *testing.T) {
	t.Run("sqlite", func(t *testing.T) {
		t.Setenv("MAG_DATABASE_URL", "")
		verifyAsyncUsage(t)
	})
	t.Run("postgres", func(t *testing.T) {
		dsn := os.Getenv("MAG_TEST_DATABASE_URL")
		if dsn == "" {
			t.Skip("set MAG_TEST_DATABASE_URL to use a disposable PostgreSQL database")
		}
		t.Setenv("MAG_DATABASE_URL", dsn)
		verifyAsyncUsage(t)
	})
}

func verifyAsyncUsage(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	var submissions, polls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprintf(w, `{"id":"job-%d","status":"queued"}`, submissions.Add(1))
		case http.MethodGet:
			switch polls.Add(1) {
			case 1:
				fmt.Fprint(w, `{"id":"job-1","status":"running"}`)
			case 2:
				fmt.Fprint(w, `{"id":"job-1","status":"completed"}`)
			case 3, 6:
				fmt.Fprint(w, `{"id":"job-1","status":"completed","duration_seconds":3.5}`)
			default:
				fmt.Fprint(w, `{"id":"job-1","status":"completed","duration_seconds":4}`)
			}
		}
	}))
	defer upstream.Close()
	directory := t.TempDir()
	groups := map[string]config.Group{"apps": {Services: map[string]config.Service{"audio": {
		BaseURL: upstream.URL, Unauthenticated: true, Adapter: "pyannote",
		Routes: []config.ServiceRoute{{Method: "POST", Path: "/v1/jobs"}, {Method: "GET", Path: "/v1/jobs/{id}"}},
	}}}}
	open := func() (*service.Proxy, *usage.Store) {
		t.Helper()
		db, err := state.Open(directory)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		budgets, err := usage.Open(ctx, db, config.DefaultUsageConfig())
		if err != nil {
			t.Fatal(err)
		}
		handler, err := service.FromStoreWithUsage(db, groups, nil, budgets)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = handler.Close() })
		return handler, budgets
	}
	original, budgets := open()
	replica, _ := open()
	first := usage.Subject{UserID: usage.NewID(), KeyID: usage.NewID(), BudgetID: usage.NewID()}
	rotated := usage.Subject{UserID: first.UserID, KeyID: usage.NewID(), BudgetID: first.BudgetID}
	for _, limit := range []usage.Limit{
		{UserID: first.UserID, Service: "audio", Unit: "concurrent_jobs", Maximum: 1},
		{UserID: first.UserID, Service: "audio", Unit: "audio_seconds", Period: "daily", Maximum: 3},
	} {
		if _, err := budgets.Set(ctx, limit); err != nil {
			t.Fatal(err)
		}
	}
	request := func(p *service.Proxy, key usage.Subject, method, path string, want int) {
		t.Helper()
		r := httptest.NewRequest(method, "/apps/audio"+path, strings.NewReader("synthetic"))
		w := httptest.NewRecorder()
		p.Serve(w, r, "apps", "audio", path, service.Caller{OwnerID: key.UserID, KeyID: key.KeyID, UsageSubject: key})
		if w.Code != want {
			t.Fatalf("%s %s: got %d (%s), want %d", method, path, w.Code, w.Body, want)
		}
	}
	request(original, first, http.MethodPost, "/v1/jobs", 202)
	request(replica, rotated, http.MethodPost, "/v1/jobs", 429)
	request(replica, rotated, http.MethodGet, "/v1/jobs/job-1", 200)
	request(original, rotated, http.MethodGet, "/v1/jobs/job-1", 200)
	request(original, rotated, http.MethodPost, "/v1/jobs", 202)
	request(original, rotated, http.MethodGet, "/v1/jobs/job-1", 200)
	request(replica, rotated, http.MethodGet, "/v1/jobs/job-1", 200)
	request(original, rotated, http.MethodPost, "/v1/jobs", 429)
	request(replica, rotated, http.MethodGet, "/v1/jobs/job-1", 200)
	request(original, rotated, http.MethodGet, "/v1/jobs/job-1", 200)
	request(replica, rotated, http.MethodGet, "/v1/jobs/job-1", 200)
	if submissions.Load() != 2 || polls.Load() != 7 {
		t.Fatalf("upstream saw %d submissions and %d polls", submissions.Load(), polls.Load())
	}
	report, err := budgets.Report(ctx, first, "daily", time.Now(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if report.Usage.Requests != 1 || report.Usage.Units["audio_seconds"] != 4 ||
		report.Usage.Gaps["audio_seconds"] != 0 || report.RotationUsage.Units["audio_seconds"] != 4 {
		t.Fatalf("unexpected submission usage: %+v, rotation: %+v", report.Usage, report.RotationUsage)
	}
}
