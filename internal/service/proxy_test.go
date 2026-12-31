package service_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/service"
)

func TestCompletionSurvivesRotationAndRestart(t *testing.T) {
	var polls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer backend" || r.Header.Get("X-Api-Key") != "" {
			t.Error("upstream received wrong credentials")
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/jobs":
			w.WriteHeader(202)
			fmt.Fprint(w, `{"id":"job-1","status":"queued"}`)
		case "GET /v1/jobs/job-1":
			polls.Add(1)
			fmt.Fprint(w, `{"id":"job-1","status":"completed","duration_seconds":3.5}`)
		default:
			t.Error("unexpected upstream route")
			w.WriteHeader(404)
		}
	}))
	defer upstream.Close()
	t.Setenv("TEST_NATIVE_TOKEN", "backend")
	groups := map[string]config.Group{"apps": {Services: map[string]config.Service{"audio": {
		BaseURL: upstream.URL, APIKeyEnv: "TEST_NATIVE_TOKEN", Adapter: "pyannote",
		Routes: []config.ServiceRoute{{Method: "POST", Path: "/v1/jobs"}, {Method: "GET", Path: "/v1/jobs/{id}"}},
	}}}}
	dir := t.TempDir()
	open := func() *service.Proxy {
		p, err := service.Open(dir, groups, nil)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	request := func(p *service.Proxy, method, path, owner, key string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		r := httptest.NewRequest(method, "/apps/audio"+path, strings.NewReader("fixture"))
		r.Header.Set("Authorization", "Bearer caller")
		r.Header.Set("X-Api-Key", "caller")
		p.Serve(w, r, "apps", "audio", r.URL.Path[len("/apps/audio"):], service.Caller{OwnerID: owner, KeyID: key})
		if w.Code != want {
			t.Fatalf("%s %s: got %d (%s), want %d", method, path, w.Code, w.Body, want)
		}
	}
	p := open()
	request(p, "POST", "/v1/jobs", "owner", "old", 202)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = open()
	defer p.Close()
	request(p, "GET", "/v1/jobs/job-1", "other", "bad", 404)
	request(p, "GET", "/v1/jobs/job-1?job_id=alien", "owner", "new", 400)
	request(p, "GET", "/v1/jobs/job-1%2F..", "owner", "new", 400)
	if polls.Load() != 0 {
		t.Fatal("unauthorized paths reached the upstream")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); p.Run(ctx) }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		events, err := p.CompletedUsage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(events) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("restart did not reconcile")
		}
		time.Sleep(10 * time.Millisecond)
	}
	for i := 0; i < 3; i++ {
		request(p, "GET", "/v1/jobs/job-1", "owner", "new", 200)
	}
	events, err := p.CompletedUsage(ctx)
	if err != nil || len(events) != 1 || events[0].KeyID != "old" || events[0].Units["audio_seconds"] != 3.5 {
		t.Fatalf("unexpected completion: %+v, %v", events, err)
	}
}

func TestGenericRoutesRejectKnownNativeAsyncPaths(t *testing.T) {
	for _, route := range []string{"/tasks", "/tasks/old", "/files/file/content", "/jobs", "/videos"} {
		s := config.Service{BaseURL: "http://example.test/adapter/v1", Unauthenticated: true,
			Routes: []config.ServiceRoute{{Method: "POST", Path: route}}}
		if err := s.Validate(); err == nil {
			t.Errorf("generic service accepted native async route %s", route)
		}
	}
}

func TestGenericProxyDoesNotFollowRedirectOrLeakCredentials(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/fixed/run" || r.URL.RawQuery != "language=en" || r.Header.Get("Authorization") != "Bearer backend" ||
			r.Header.Get("Cookie") != "" || r.Header.Get("Proxy-Authorization") != "" || r.Header.Get("X-Api-Key") != "" {
			t.Error("upstream got unexpected routing or credentials")
		}
		w.Header().Set("Location", "https://example.test/bypass")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer upstream.Close()
	t.Setenv("TEST_NATIVE_TOKEN", "backend")
	groups := map[string]config.Group{"apps": {Services: map[string]config.Service{"sync": {
		BaseURL: upstream.URL + "/fixed", APIKeyEnv: "TEST_NATIVE_TOKEN",
		Routes: []config.ServiceRoute{{Method: "POST", Path: "/run", Query: []string{"language"}}},
	}}}}
	p, err := service.Open(t.TempDir(), groups, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	r := httptest.NewRequest("POST", "/apps/sync/run?language=en", strings.NewReader("native"))
	r.Header.Set("Authorization", "Bearer caller")
	r.Header.Set("X-Api-Key", "caller")
	r.Header.Set("Proxy-Authorization", "caller")
	r.Header.Set("Cookie", "credential=caller")
	w := httptest.NewRecorder()
	p.Serve(w, r, "apps", "sync", "/run", service.Caller{OwnerID: "owner", KeyID: "key"})
	if w.Code != http.StatusBadGateway || w.Header().Get("Location") != "" {
		t.Fatalf("unsafe redirect response: %d %#v", w.Code, w.Header())
	}
}

func TestMinerUUploadAndRangedDownloadRemainOwned(t *testing.T) {
	var uploads atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/tasks":
			w.WriteHeader(202)
			fmt.Fprint(w, `{"task_id":"task-1","status":"waiting-file","files":[{"file_id":"file-1","status":"waiting-file","upload":{"url":"http://backend/private","headers":{"Authorization":"private"}}}]}`)
		case "PUT /v1/tasks/task-1/uploads/file-1":
			uploads.Add(1)
			fmt.Fprint(w, `{"task_id":"task-1","file_id":"file-1"}`)
		case "GET /v1/tasks/task-1":
			fmt.Fprint(w, `{"task_id":"task-1","status":"completed","files":[{"file_id":"file-1","status":"completed","result_url":"http://backend/private","parse":{"page_count":100}}]}`)
		case "GET /v1/files/file-1/content":
			w.Header().Set("Retry-After", "1")
			w.Header().Set("Content-Range", "bytes 0-2/30")
			if r.Header.Get("Range") != "bytes=0-2" {
				t.Error("range header not forwarded")
			}
			w.WriteHeader(206)
			fmt.Fprint(w, "zip")
		default:
			t.Errorf("unexpected upstream route: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer upstream.Close()
	cfg := config.Service{BaseURL: upstream.URL, Adapter: "mineru", Unauthenticated: true, Routes: []config.ServiceRoute{
		{Method: "POST", Path: "/v1/tasks"}, {Method: "PUT", Path: "/v1/tasks/{id}/uploads/{file}"},
		{Method: "GET", Path: "/v1/tasks/{id}"}, {Method: "GET", Path: "/v1/files/{file}/content"},
	}}
	groups := map[string]config.Group{"apps": {Services: map[string]config.Service{"mineru": cfg}},
		"other": {Services: map[string]config.Service{"mineru": cfg}}}
	p, err := service.Open(t.TempDir(), groups, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	call := func(group, owner, method, path string, status int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		r := httptest.NewRequest(method, "/"+group+"/mineru"+path, strings.NewReader("data"))
		r.Header.Set("Range", "bytes=0-2")
		p.Serve(w, r, group, "mineru", path, service.Caller{OwnerID: owner, KeyID: "key"})
		if w.Code != status {
			t.Fatalf("%s %s returned %d (%s), want %d", method, path, w.Code, w.Body, status)
		}
		return w
	}
	w := call("apps", "first", "POST", "/v1/tasks", 202)
	if !strings.Contains(w.Body.String(), "/apps/mineru/v1/tasks/task-1/uploads/file-1") ||
		strings.Contains(w.Body.String(), "private") {
		t.Fatalf("unsafe upload action: %s", w.Body)
	}
	call("apps", "second", "PUT", "/v1/tasks/task-1/uploads/file-1", 404)
	call("apps", "first", "PUT", "/v1/tasks/task-1/uploads/foreign", 404)
	call("apps", "first", "PUT", "/v1/tasks/task-1/uploads/file-1", 200)
	if uploads.Load() != 1 {
		t.Fatalf("got %d uploads, want 1", uploads.Load())
	}
	w = call("apps", "first", "GET", "/v1/tasks/task-1", 200)
	if !strings.Contains(w.Body.String(), "/apps/mineru/v1/files/file-1/content") ||
		strings.Contains(w.Body.String(), "private") {
		t.Fatalf("unsafe result URL: %s", w.Body)
	}
	call("apps", "second", "GET", "/v1/files/file-1/content", 404)
	call("other", "first", "GET", "/v1/files/file-1/content", 404)
	w = call("apps", "first", "GET", "/v1/files/file-1/content", 206)
	if w.Body.String() != "zip" || w.Header().Get("Content-Range") != "bytes 0-2/30" {
		t.Fatalf("range response: %s %#v", w.Body, w.Header())
	}
	events, err := p.CompletedUsage(t.Context())
	if err != nil || len(events) != 1 || events[0].Units["documents"] != 1 || events[0].Units["pages"] != 100 {
		t.Fatalf("unexpected completion: %+v, %v", events, err)
	}
}

func TestSubmissionSurvivesDisconnectWithManagedLifecycle(t *testing.T) {
	client, disconnect := context.WithCancel(t.Context())
	lifecycle, revoke := context.WithCancel(t.Context())
	defer disconnect()
	defer revoke()
	var submissions atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			submissions.Add(1)
			disconnect()
			w.WriteHeader(202)
		}
		fmt.Fprint(w, `{"id":"job-1","status":"completed","duration_seconds":3.5}`)
	}))
	defer upstream.Close()
	groups := map[string]config.Group{"apps": {Services: map[string]config.Service{"audio": {
		BaseURL: upstream.URL, Unauthenticated: true, Adapter: "pyannote",
		Routes: []config.ServiceRoute{{Method: "POST", Path: "/v1/jobs"}},
	}}}}
	p, err := service.Open(t.TempDir(), groups, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	caller := service.Caller{OwnerID: "owner", KeyID: "key", Lifecycle: lifecycle}
	r := httptest.NewRequestWithContext(client, "POST", "/apps/audio/v1/jobs", strings.NewReader("audio"))
	p.Serve(httptest.NewRecorder(), r, "apps", "audio", "/v1/jobs", caller)
	events, err := p.CompletedUsage(t.Context())
	if err != nil || len(events) != 1 || events[0].Units["audio_seconds"] != 3.5 {
		t.Fatalf("completion after disconnect: %+v, %v", events, err)
	}

	revoke()
	r = httptest.NewRequest("POST", "/apps/audio/v1/jobs", strings.NewReader("audio"))
	p.Serve(httptest.NewRecorder(), r, "apps", "audio", "/v1/jobs", caller)
	if submissions.Load() != 1 {
		t.Fatal("revoked lifecycle admitted upstream submission")
	}
}

func TestGLiNERRecordsSuccessfulText(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
		}
		fmt.Fprint(w, `{"result":{}}`)
	}))
	defer upstream.Close()
	groups := map[string]config.Group{"apps": {Services: map[string]config.Service{"gliner": {
		BaseURL: upstream.URL, Unauthenticated: true, Adapter: "gliner",
		Routes: []config.ServiceRoute{{Method: "POST", Path: "/v1/entities"}},
	}}}}
	var event service.Event
	p, err := service.Open(t.TempDir(), groups, func(e service.Event) { event = e })
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// Flush the declared body to the upstream while the writer is still open.
	// The transport can receive the response before its extra read reaches EOF.
	document := `{"text":"example","labels":["name"]}` + strings.Repeat(" ", 8<<10)
	body, writer := io.Pipe()
	defer writer.Close()
	defer body.Close()
	go func() { _, _ = io.WriteString(writer, document) }()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	r := httptest.NewRequestWithContext(ctx, "POST", "/apps/gliner/v1/entities", body)
	r.ContentLength = int64(len(document))
	w := httptest.NewRecorder()
	p.Serve(w, r, "apps", "gliner", "/v1/entities", service.Caller{OwnerID: "owner", KeyID: "key"})
	if w.Code != 200 || event.Operation != "entities" || event.Units["texts"] != 1 || event.InputBytes <= 0 || event.OutputBytes <= 0 {
		t.Fatalf("unexpected GLiNER response: %d, %+v", w.Code, event)
	}
}

func TestVideoFillsMissingTerminalUsageAcrossConcurrentPolls(t *testing.T) {
	var phase atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/videos":
			fmt.Fprint(w, `{"id":"video-1","object":"video","status":"queued"}`)
		case "GET /v1/videos/video-1":
			switch phase.Load() {
			case 0:
				fmt.Fprint(w, `{"id":"video-1","object":"video","status":"completed"}`)
			case 1:
				fmt.Fprint(w, `{"id":"video-1","object":"video","status":"completed","seconds":3.5}`)
			case 2:
				fmt.Fprint(w, `{"id":"video-1","object":"video","status":"completed","seconds":5}`)
			default:
				fmt.Fprint(w, `{"id":"video-1","object":"video","status":"failed"}`)
			}
		case "GET /v1/videos/video-1/content":
			if r.Header.Get("Range") != "bytes=0-2" {
				t.Error("range header not forwarded")
			}
			w.Header().Set("Content-Range", "bytes 0-2/30")
			w.WriteHeader(206)
			fmt.Fprint(w, "mp4")
		default:
			t.Errorf("unexpected upstream route: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer upstream.Close()
	groups := map[string]config.Group{"user": {Services: map[string]config.Service{"video": {
		BaseURL: upstream.URL, Unauthenticated: true, Adapter: "video",
		Routes: []config.ServiceRoute{
			{Method: "POST", Path: "/v1/videos"}, {Method: "GET", Path: "/v1/videos/{id}"},
			{Method: "GET", Path: "/v1/videos/{id}/content"},
		},
	}}}}
	dir := t.TempDir()
	p, err := service.Open(dir, groups, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	request := func(method, path, key string, want int) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(method, "/user/video"+path, strings.NewReader(`{"prompt":"example"}`))
		if strings.HasSuffix(path, "/content") {
			r.Header.Set("Range", "bytes=0-2")
		}
		p.Serve(w, r, "user", "video", path, service.Caller{OwnerID: "owner", KeyID: key})
		if w.Code != want {
			t.Errorf("%s %s got %d (%s), want %d", method, path, w.Code, w.Body, want)
		}
		return w
	}
	request("POST", "/v1/videos", "original", 200)
	request("GET", "/v1/videos/video-1", "rotated", 200)
	initial, err := p.CompletedUsage(t.Context())
	if err != nil || len(initial) != 1 || initial[0].Missing["generated_seconds"] != 1 || initial[0].Count != 1 {
		t.Fatalf("completion with missing duration: %+v, %v", initial, err)
	}

	phase.Store(1)
	var polls sync.WaitGroup
	for range 16 {
		polls.Go(func() { request("GET", "/v1/videos/video-1", "rotated", 200) })
	}
	polls.Wait()
	phase.Store(2)
	request("GET", "/v1/videos/video-1", "rotated", 200)
	phase.Store(3)
	request("GET", "/v1/videos/video-1", "rotated", 200)
	w := request("GET", "/v1/videos/video-1/content", "rotated", 206)
	if w.Body.String() != "mp4" || w.Header().Get("Content-Range") != "bytes 0-2/30" {
		t.Fatalf("ranged video response: %s %#v", w.Body, w.Header())
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := service.Open(dir, groups, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	final, err := reopened.CompletedUsage(t.Context())
	if err != nil || len(final) != 1 || final[0].Missing["generated_seconds"] != 0 ||
		final[0].Units["generated_seconds"] != 5 || final[0].Units["jobs"] != 1 || final[0].Count != 1 ||
		final[0].Outcome != "success" || final[0].KeyID != "original" {
		t.Fatalf("reconciled completion: %+v, %v", final, err)
	}
}

func TestPyannoteCancellationRequiresJobOwner(t *testing.T) {
	var cancellations atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/jobs":
			w.WriteHeader(202)
			fmt.Fprint(w, `{"id":"job-1","status":"queued","duration_seconds":3.5}`)
		case "DELETE /v1/jobs/job-1":
			cancellations.Add(1)
			fmt.Fprint(w, `{"id":"job-1","status":"cancelled","duration_seconds":3.5}`)
		default:
			t.Errorf("unexpected upstream route: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer upstream.Close()
	groups := map[string]config.Group{"apps": {Services: map[string]config.Service{"audio": {
		BaseURL: upstream.URL, Unauthenticated: true, Adapter: "pyannote",
		Routes: []config.ServiceRoute{{Method: "POST", Path: "/v1/jobs"}, {Method: "DELETE", Path: "/v1/jobs/{id}"}},
	}}}}
	p, err := service.Open(t.TempDir(), groups, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	request := func(method, path, owner, key string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		r := httptest.NewRequest(method, "/apps/audio"+path, strings.NewReader("audio"))
		p.Serve(w, r, "apps", "audio", path, service.Caller{OwnerID: owner, KeyID: key})
		if w.Code != want {
			t.Fatalf("%s %s got %d (%s), want %d", method, path, w.Code, w.Body, want)
		}
	}
	request("POST", "/v1/jobs", "owner", "original", 202)
	request("DELETE", "/v1/jobs/job-1", "other", "other", 404)
	request("DELETE", "/v1/jobs/job-1", "owner", "replacement", 200)
	events, err := p.CompletedUsage(t.Context())
	if cancellations.Load() != 1 || err != nil || len(events) != 1 ||
		events[0].Outcome != "cancelled" || events[0].KeyID != "original" || len(events[0].Units) != 0 {
		t.Fatalf("unexpected cancelled job: %+v, %v, %d upstream cancellations", events, err, cancellations.Load())
	}
}

func TestReplicasClaimJobOnce(t *testing.T) {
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
			var polls atomic.Int64
			seen := make(chan struct{})
			teardown := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(teardown) })
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					w.WriteHeader(http.StatusAccepted)
					fmt.Fprint(w, `{"id":"job-1","status":"queued"}`)
					return
				}
				if polls.Add(1) == 1 {
					close(seen)
				}
				select {
				case <-teardown:
				case <-r.Context().Done():
					return
				}
				fmt.Fprint(w, `{"id":"job-1","status":"completed","duration_seconds":3.5}`)
			}))
			defer upstream.Close()
			defer unblock()
			groups := map[string]config.Group{"test": {Services: map[string]config.Service{"audio": {
				BaseURL: upstream.URL, Adapter: "pyannote", Unauthenticated: true,
				Routes: []config.ServiceRoute{{Method: "POST", Path: "/v1/jobs"}, {Method: "GET", Path: "/v1/jobs/{id}"}},
			}}}}
			replicas := make([]*service.Proxy, 2)
			for i := range replicas {
				p, err := service.Open(dir, groups, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer p.Close()
				replicas[i] = p
			}
			w := httptest.NewRecorder()
			replicas[0].Serve(w, httptest.NewRequest(http.MethodPost, "/test/audio/v1/jobs", strings.NewReader("fixture")), "test", "audio", "/v1/jobs", service.Caller{OwnerID: dir, KeyID: dir})
			if w.Code != http.StatusAccepted {
				t.Fatalf("submission: %d %s", w.Code, w.Body)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			var workers sync.WaitGroup
			defer func() { unblock(); cancel(); workers.Wait() }()
			for _, p := range replicas {
				workers.Go(func() { p.Run(ctx) })
			}
			select {
			case <-seen:
			case <-ctx.Done():
				t.Fatal("no replica polled the pending job")
			}
			// Give both reconcilers a chance to observe the due job while the first
			// upstream poll is in flight.
			time.Sleep(100 * time.Millisecond)
			unblock()
			for ctx.Err() == nil {
				events, err := replicas[1].CompletedUsage(ctx)
				if err != nil {
					t.Fatal(err)
				}
				for _, event := range events {
					if event.OwnerID != dir {
						continue
					}
					if event.Count != 1 || event.Units["audio_seconds"] != 3.5 || polls.Load() != 1 {
						t.Fatalf("polls = %d, completion = %+v", polls.Load(), event)
					}
					return
				}
				time.Sleep(time.Millisecond)
			}
			t.Fatal("replicas did not share the terminal result")
		})
	}
}
