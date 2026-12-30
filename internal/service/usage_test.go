package service_test

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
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
	report, err := budgets.Report(ctx, first, "lifetime", time.Now(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if report.Usage.Requests != 1 || report.Usage.Units["audio_seconds"] != 4 ||
		report.Usage.Gaps["audio_seconds"] != 0 || report.RotationUsage.Units["audio_seconds"] != 4 {
		t.Fatalf("unexpected submission usage: %+v, rotation: %+v", report.Usage, report.RotationUsage)
	}
	if report.Historical != nil && report.Historical.Jobs != nil {
		t.Fatalf("post-activation job appeared in historical totals: %+v", report.Historical.Jobs)
	}
}

func TestRunningLegacyJobOccupiesCapacityUntilTerminal(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			dsn := ""
			if backend == "postgres" {
				dsn = os.Getenv("MAG_TEST_DATABASE_URL")
				if dsn == "" {
					t.Skip("set MAG_TEST_DATABASE_URL to use a disposable PostgreSQL database")
				}
				pool, err := sql.Open("pgx", dsn)
				if err != nil {
					t.Fatal(err)
				}
				defer pool.Close()
				schema := "job_migration_" + strings.ReplaceAll(usage.NewID(), "-", "")
				if _, err := pool.Exec("CREATE SCHEMA " + schema); err != nil {
					t.Fatal(err)
				}
				defer pool.Exec("DROP SCHEMA " + schema + " CASCADE")
				uri, err := url.Parse(dsn)
				if err != nil {
					t.Fatal(err)
				}
				query := uri.Query()
				query.Set("search_path", schema)
				uri.RawQuery = query.Encode()
				dsn = uri.String()
			}
			t.Setenv("MAG_DATABASE_URL", dsn)
			ctx := t.Context()
			db, err := state.Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var submitted atomic.Int32
			var lateAvailable atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					w.WriteHeader(202)
					switch submitted.Add(1) {
					case 1:
						fmt.Fprint(w, `{"id":"legacy-job","status":"queued"}`)
					case 3:
						fmt.Fprint(w, `{"id":"prior-terminal","status":"completed"}`)
					}
					return
				}
				if r.URL.Path == "/v1/jobs/prior-terminal" && lateAvailable.Load() {
					fmt.Fprint(w, `{"id":"prior-terminal","status":"completed","duration_seconds":2}`)
					return
				}
				fmt.Fprint(w, `{"id":"legacy-job","status":"completed","duration_seconds":3.5}`)
			}))
			defer server.Close()
			groups := map[string]config.Group{"apps": {Services: map[string]config.Service{"audio": {
				BaseURL: server.URL, Unauthenticated: true, Adapter: "pyannote",
				Routes: []config.ServiceRoute{{Method: "POST", Path: "/v1/jobs"}, {Method: "GET", Path: "/v1/jobs/{id}"}},
			}}}}
			key := usage.NewID()
			subject := usage.Subject{UserID: usage.NewID(), KeyID: key, BudgetID: key}
			request := func(p *service.Proxy, method, path string, want int) {
				t.Helper()
				r := httptest.NewRequest(method, "/apps/audio"+path, nil)
				w := httptest.NewRecorder()
				p.Serve(w, r, "apps", "audio", path, service.Caller{OwnerID: subject.UserID, KeyID: key, UsageSubject: subject})
				if w.Code != want {
					t.Fatalf("%s %s got %d, want %d: %s", method, path, w.Code, want, w.Body)
				}
			}
			legacy, err := service.FromStore(db, groups, nil)
			if err != nil {
				t.Fatal(err)
			}
			request(legacy, http.MethodPost, "/v1/jobs", 202)
			request(legacy, http.MethodPost, "/v1/jobs", 502)
			request(legacy, http.MethodPost, "/v1/jobs", 202)
			// A crash can leave the original submission timestamp. Normal legacy
			// error handling instead wrote zero to indicate an unknown outcome.
			if _, err := db.DB.ExecContext(ctx, state.Bind(db.Postgres, `UPDATE mag_job_submissions SET since=? WHERE key_id=?`),
				time.Now().Unix(), key); err != nil {
				t.Fatal(err)
			}
			legacy.Close()
			budgets, err := usage.Open(ctx, db, config.DefaultUsageConfig())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := budgets.Set(ctx, usage.Limit{BudgetID: key, Unit: "concurrent_jobs", Maximum: 1}); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				p, err := service.FromStoreWithUsage(db, groups, nil, budgets)
				if err != nil {
					t.Fatal(err)
				}
				defer p.Close()
				report, err := budgets.Report(ctx, subject, "lifetime", time.Now(), []string{key})
				if err != nil || len(report.ActiveJobs) != 2 || report.ActiveJobs[0].Status != "running" ||
					report.ActiveJobs[0].StartedAt != nil || report.ActiveJobs[1].Status != "uncertain" ||
					report.ActiveJobs[1].StartedAt == nil || report.ActiveJobs[1].ExpiresAt == nil {
					t.Fatalf("migrated active jobs = %+v (%v)", report.ActiveJobs, err)
				}
				request(p, http.MethodPost, "/v1/jobs", 429)
			}
			p, err := service.FromStoreWithUsage(db, groups, nil, budgets)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			request(p, http.MethodGet, "/v1/jobs/legacy-job", 200)
			lateAvailable.Store(true)
			request(p, http.MethodGet, "/v1/jobs/prior-terminal", 200)
			report, err := budgets.Report(ctx, subject, "lifetime", time.Now(), []string{key})
			if err != nil || len(report.ActiveJobs) != 1 || report.ActiveJobs[0].Status != "uncertain" ||
				report.Usage.Units["audio_seconds"] != 0 ||
				report.Historical == nil || report.Historical.Jobs == nil || report.Historical.Jobs.Units["audio_seconds"] != 5.5 ||
				report.Historical.Jobs.Gaps["audio_seconds"] != 0 || report.Historical.Jobs.Requests != 2 {
				t.Fatalf("legacy terminal result = %+v (%v)", report, err)
			}
			if err := budgets.UpdateJob(ctx, report.ActiveJobs[0].ID, "released"); err != nil {
				t.Fatal(err)
			}
			report, err = budgets.Report(ctx, subject, "lifetime", time.Now(), []string{key})
			if err != nil || len(report.ActiveJobs) != 0 {
				t.Fatalf("manual release = %+v (%v)", report.ActiveJobs, err)
			}
		})
	}
}
