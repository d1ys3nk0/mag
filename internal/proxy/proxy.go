// Package proxy forwards provider traffic without interpreting its payload.
package proxy

import (
	"context"
	"crypto/subtle"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Source resolves supported routes and supplies the selected profile's authorization.
// Target returns a complete fixed destination path, or a status code on rejection.
type Source interface {
	Target(method, path string) (*url.URL, int)
	Authorization(context.Context) (http.Header, uint64, error)
	Invalidate(uint64)
}

type handler struct {
	resolve   Resolve
	key       string
	transport *http.Transport
	record    Recorder
	monitor   bool
}

// New creates a proxy. A non-empty key requires incoming bearer authentication.
func New(source Source, key string) http.Handler {
	return NewRouter(func(method, path string) (Route, int) {
		target, status := source.Target(method, path)
		return Route{Path: path, Target: target, Select: func(context.Context, http.Header) (Source, int) { return source, 0 }}, status
	}, key)
}

// Route describes a validated route and its subscription selection.
type Route struct {
	Local map[string]Endpoint
	// DeferredWebSocket permits canonical first-frame identity for a pooled upgrade.
	DeferredWebSocket bool

	// BindWebSocketFrames preserves upstream negotiation before binding a fixed subscription.
	BindWebSocketFrames bool
	ResponsesHTTPCompat bool
	Path                string
	Target              *url.URL
	Models              interface{ Allows(string) bool }
	Select              func(context.Context, http.Header) (Source, int)
}
type Resolve func(method, path string) (Route, int)

// NewRouter creates a proxy with dynamic routing.
func NewRouter(resolve Resolve, key string) http.Handler {
	return NewObservedRouter(resolve, key, nil)
}

func NewObservedRouter(resolve Resolve, key string, record Recorder) http.Handler {
	return newRouter(resolve, key, record, false)
}

// NewMonitoredRouter includes generation metadata in the recorded events.
func NewMonitoredRouter(resolve Resolve, record Recorder) http.Handler {
	return newRouter(resolve, "", record, true)
}

func newRouter(resolve Resolve, key string, record Recorder, monitor bool) http.Handler {
	return &handler{resolve: resolve, key: key, record: record, monitor: monitor, transport: &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 120 * time.Second,
		ExpectContinueTimeout: time.Second,
		DisableCompression:    true,
		// Avoid automatic transport retries, including requests carrying idempotency keys.
		DisableKeepAlives: true,
	}}
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.key != "" && !validKey(r.Header.Values("Authorization"), h.key) {
		http.Error(w, "mag: unauthorized", http.StatusUnauthorized)
		return
	}
	// Absolute-form requests and ambiguous encodings are never interpreted as destinations.
	if r.URL.IsAbs() || r.URL.Host != "" || r.URL.RawPath != "" || strings.Contains(r.URL.Path, "//") || strings.Contains(r.URL.Path, "\\") {
		http.Error(w, "mag: invalid request target", http.StatusBadRequest)
		return
	}
	if _, err := url.QueryUnescape(r.URL.RawQuery); err != nil {
		http.Error(w, "mag: invalid query", http.StatusBadRequest)
		return
	}
	route, code := h.resolve(r.Method, r.URL.Path)
	if code != 0 {
		http.Error(w, http.StatusText(code), code)
		return
	}
	if upgrade := r.Header.Get("Upgrade"); upgrade != "" && (r.Method != http.MethodGet || route.Path != "/v1/responses" || !strings.EqualFold(upgrade, "websocket")) {
		http.Error(w, "mag: unsupported upgrade", http.StatusBadRequest)
		return
	}
	if route.ResponsesHTTPCompat && strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		http.Error(w, "mag: Responses API compatibility mode is HTTP-only", http.StatusBadRequest)
		return
	}
	var observed *turn
	var body *observedBody
	var recorded, monitorForwarded bool
	var capture *capturedRequest
	var session sessionObservation
	finish := func(outcome string) {
		if !recorded {
			if monitorForwarded {
				metadata := session.parse(capture.payload())
				if route.ResponsesHTTPCompat || !metadata.warmup {
					observed.session = &metadata.Session
				}
			}
			observed.finish(r.Context(), h.record, "http", outcome)
			recorded = true
		}
	}
	if h.record != nil && r.Method == http.MethodPost && (route.Path == "/v1/responses" || route.Path == "/v1/responses/compact") {
		observed = &turn{start: time.Now()}
		defer func() {
			outcome := "error"
			if r.Context().Err() != nil {
				outcome = "canceled"
			} else if body != nil && !body.eof && body.readError == nil {
				outcome = "canceled"
			}
			finish(outcome)
		}()
	}
	if route.Local != nil && route.Path == "/v1/models" {
		h.discover(w, r, route)
		return
	}
	var model string
	compat := route.ResponsesHTTPCompat && r.Method == http.MethodPost && route.Path == "/v1/responses"
	if (route.Models != nil || route.Local != nil || compat) && r.Method == http.MethodPost && (route.Path == "/v1/responses" || route.Path == "/v1/responses/compact") {
		if status := inspectRequest(r, route.Models, &model, compat || route.Local != nil); status != 0 {
			http.Error(w, http.StatusText(status), status)
			return
		}
	}
	target := route.Target
	endpoint, local := route.Local[model]
	if route.Local != nil && !local && route.Select == nil {
		http.Error(w, "mag: unknown model", http.StatusNotFound)
		return
	}
	if observed != nil && (local || listedModel(route.Models, model)) {
		observed.model = model
	}
	compatStreamRequested := false
	if compat {
		if h.monitor && observed != nil {
			// The adapter removes client_metadata from the forwarded payload.
			capture = captureRequest(r)
		}
		var status int
		compatStreamRequested, status = normalizeResponsesHTTPRequest(r)
		if status != 0 {
			http.Error(w, http.StatusText(status), status)
			return
		}
	}
	if route.DeferredWebSocket && strings.EqualFold(r.Header.Get("Upgrade"), "websocket") &&
		len(r.Header.Values("Thread-Id")) == 0 && len(r.Header.Values("Session-Id")) == 0 {
		h.restrictedWebSocket(w, r, target, nil, nil, 0, route, true)
		return
	}
	var source Source
	var generation uint64
	var status int
	auth := make(http.Header)
	if local {
		target = endpoint.Target
		if !endpoint.Unauthenticated {
			if endpoint.Token == "" {
				http.Error(w, "mag: missing upstream credential", http.StatusServiceUnavailable)
				return
			}
			auth.Set("Authorization", "Bearer "+endpoint.Token)
		}
	} else {
		source, auth, generation, status = authorizeRoute(r.Context(), route, r.Header)
		if status == 0 && route.Local != nil {
			target, status = source.Target(r.Method, route.Path)
		}
		if status != 0 {
			http.Error(w, http.StatusText(status), status)
			return
		}
	}

	if target == nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" {
		http.Error(w, "mag: invalid provider destination", http.StatusBadGateway)
		return
	}

	if (route.Models != nil || h.record != nil || route.BindWebSocketFrames) && strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		h.restrictedWebSocket(w, r, target, auth, source, generation, route, false)
		return
	}
	if h.monitor && observed != nil && route.Path == "/v1/responses" {
		session = observeSession(r)
		if capture == nil {
			capture = captureRequest(r)
		}
		monitorForwarded = true
	}
	var upgraded *upgradeBody
	p := &httputil.ReverseProxy{
		Transport:     h.transport,
		FlushInterval: -1,
		ErrorLog:      log.New(io.Discard, "", 0),
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = target.Scheme
			pr.Out.URL.Host = target.Host
			pr.Out.URL.Path = target.Path
			pr.Out.URL.RawPath = target.RawPath
			pr.Out.URL.RawQuery = pr.In.URL.RawQuery
			pr.Out.Host = target.Host
			for name := range pr.Out.Header {
				lower := strings.ToLower(name)
				if lower == "authorization" || lower == "x-api-key" || lower == "proxy-authorization" || lower == "cookie" || lower == "forwarded" || lower == "x-real-ip" || strings.HasPrefix(lower, "x-forwarded-") || strings.HasPrefix(lower, "x-mag-") || lower == "chatgpt-account-id" {
					pr.Out.Header.Del(name)
				}
			}
			if local {
				pr.Out.URL.RawQuery = ""
				pr.Out.Header = localHeaders(pr.Out.Header)
				pr.Out.Trailer = nil
			}
			for name, values := range auth {
				pr.Out.Header[name] = append([]string(nil), values...)
			}
			if observed != nil {
				pr.Out.Header.Del("Accept-Encoding")
			}
			if _, ok := pr.Out.Header["User-Agent"]; !ok {
				pr.Out.Header["User-Agent"] = nil
			}
		},
		ModifyResponse: func(response *http.Response) error {
			if compat {
				if err := prepareCompatStream(response); err != nil {
					return err
				}
			}
			if route.Models != nil && r.Method == http.MethodGet && route.Path == "/v1/models" && response.StatusCode >= 200 && response.StatusCode < 300 {
				if err := filterCatalog(response, route.Models); err != nil {
					return err
				}
			}
			if observed != nil {
				if response.StatusCode >= 200 && response.StatusCode < 300 {
					body = observeBody(response, observed, func() { finish("success") })
					response.Body = body
				}
			}
			if compat {
				if err := compatResponse(response, compatStreamRequested, []string{strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), strings.TrimPrefix(auth.Get("Authorization"), "Bearer ")}); err != nil {
					return err
				}
			}
			response.Header.Del("Set-Cookie")
			response.Trailer.Del("Set-Cookie")
			if response.StatusCode != http.StatusSwitchingProtocols {
				response.Body = &filteredTrailers{ReadCloser: response.Body, trailer: response.Trailer}
			} else if body, ok := response.Body.(io.ReadWriteCloser); ok {
				upgraded = &upgradeBody{ReadWriteCloser: body}
				response.Body = upgraded
			}
			if source != nil && response.StatusCode == http.StatusUnauthorized {
				source.Invalidate(generation)
			}
			if response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 {
				notifyUnavailable(source)
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() != nil {
				return
			}
			notifyUnavailable(source)
			if compat {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadGateway)
				_, _ = io.WriteString(w, `{"error":{"message":"Upstream request failed","type":"adapter_error"}}`)
				return
			}
			var timeout net.Error
			if errors.As(err, &timeout) && timeout.Timeout() {
				http.Error(w, "mag: upstream timeout", http.StatusGatewayTimeout)
				return
			}
			http.Error(w, "mag: upstream unavailable", http.StatusBadGateway)
		},
	}
	// ReverseProxy closes the upgraded backend in a separate goroutine.
	// Wait for that same close before returning to the admission gate.
	defer func() {
		if upgraded != nil {
			_ = upgraded.Close()
		}
	}()
	p.ServeHTTP(w, r)
}

type upgradeBody struct {
	io.ReadWriteCloser
	once sync.Once
	err  error
}

func (b *upgradeBody) Close() error {
	b.once.Do(func() { b.err = b.ReadWriteCloser.Close() })
	return b.err
}

func (b *upgradeBody) CloseWrite() error {
	if body, ok := b.ReadWriteCloser.(interface{ CloseWrite() error }); ok {
		return body.CloseWrite()
	}
	return http.ErrNotSupported
}

func validKey(headers []string, key string) bool {
	if len(headers) != 1 {
		return false
	}
	scheme, token, ok := strings.Cut(headers[0], " ")
	return ok && strings.EqualFold(scheme, "Bearer") && subtle.ConstantTimeCompare([]byte(token), []byte(key)) == 1
}

// filteredTrailers removes upstream cookies both before and after the body is read.
type filteredTrailers struct {
	io.ReadCloser
	trailer http.Header
}

func (b *filteredTrailers) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.trailer.Del("Set-Cookie")
	}
	return n, err
}

func (b *filteredTrailers) Close() error {
	err := b.ReadCloser.Close()
	b.trailer.Del("Set-Cookie")
	return err
}

// notifyUnavailable lets a router avoid an unhealthy source on later requests.
func notifyUnavailable(source Source) {
	if observer, ok := source.(interface{ Unavailable() }); ok {
		observer.Unavailable()
	}
}

func authorizeRoute(ctx context.Context, route Route, headers http.Header) (Source, http.Header, uint64, int) {
	if ctx.Err() != nil {
		return nil, nil, 0, http.StatusServiceUnavailable
	}
	if route.Select == nil {
		return nil, nil, 0, http.StatusBadGateway
	}
	source, status := route.Select(ctx, headers.Clone())
	if status != 0 {
		return nil, nil, 0, status
	}
	if source == nil {
		return nil, nil, 0, http.StatusBadGateway
	}
	auth, generation, err := source.Authorization(ctx)
	if err != nil || len(auth.Values("Authorization")) != 1 || auth.Get("Authorization") == "" {
		return nil, nil, 0, http.StatusServiceUnavailable
	}
	if requested := headers.Values("Chatgpt-Account-Id"); len(requested) > 0 &&
		(len(requested) != 1 || requested[0] != auth.Get("Chatgpt-Account-Id")) {
		return nil, nil, 0, http.StatusBadRequest
	}
	return source, auth, generation, 0
}
