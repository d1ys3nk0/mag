// Package proxy forwards provider traffic and adapts supported API formats.
package proxy

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/d1ys3nk0/mag/internal/usage"
)

// Source resolves supported routes and supplies the selected profile's authorization.
// Target returns a complete fixed destination path, or a status code on rejection.
type Source interface {
	Target(method, path string) (*url.URL, int)
	Authorization(context.Context) (http.Header, uint64, error)
	Invalidate(uint64)
}

type handler struct {
	resolve    Resolve
	key        string
	transport  *http.Transport
	record     Recorder
	accounting Recorder
	monitor    bool
	budgets    UsageChecker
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
	Local    map[string]Endpoint
	GroupAPI bool
	// DeferredWebSocket permits canonical first-frame identity for a pooled upgrade.
	DeferredWebSocket bool

	// BindWebSocketFrames preserves upstream negotiation before binding a fixed subscription.
	BindWebSocketFrames     bool
	ResponsesHTTPCompat     bool
	DisableResponsesLiteFor []string
	Path                    string
	Target                  *url.URL
	Models                  interface{ Allows(string) bool }
	Select                  func(context.Context, http.Header) (Source, int)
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

func newRouter(resolve Resolve, key string, record Recorder, monitor bool) *handler {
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
	var observed *turn
	var body *observedBody
	var capture *capturedRequest
	var session sessionObservation
	var monitorForwarded, websocketHandled bool
	websocketRequest := strings.EqualFold(r.Header.Get("Upgrade"), "websocket")
	if h.accounting != nil && !websocketRequest {
		r = r.WithContext(context.WithValue(r.Context(), usageRequestIDKey{}, usage.NewID()))
	}
	started := time.Now()
	var model string
	if h.record != nil {
		observed = &turn{start: started, operation: pathOperation(r.URL.Path)}
		writer := &countedResponse{ResponseWriter: w}
		w = writer
		incoming := &countedBody{ReadCloser: r.Body}
		if r.Body != nil && r.Body != http.NoBody {
			r.Body = incoming
		}
		defer func() {
			if websocketHandled {
				return
			}
			outcome := "error"
			switch {
			case observed.outcome == "" && (r.Context().Err() != nil || (body != nil && !body.eof && body.readError == nil)):
				outcome = "canceled"
				observed.outcome = outcome
			case observed.outcome == "" && body != nil && body.readError != nil:
				observed.outcome = "error"
			case writer.status >= 400 && writer.status < 500:
				if writer.status == http.StatusForbidden || writer.status == http.StatusUnauthorized {
					outcome = "denied"
				}
			case writer.status >= 200 && writer.status < 400 && (body == nil || !body.sse):
				outcome = "success"
			}
			if monitorForwarded {
				metadata := session.parse(capture.payload())
				if observed.compatMonitoring || !metadata.warmup {
					observed.session = &metadata.Session
				}
			}
			observed.status = writer.status
			observed.requestedModel = model
			observed.bytesIn, observed.bytesOut = incoming.bytes.Load(), writer.bytes
			if websocketRequest {
				observed.connection = true
				observed.finish(r.Context(), h.record, "websocket", outcome)
				return
			}
			observed.finish(r.Context(), h.record, "http", outcome)
		}()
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
	if grant, ok := r.Context().Value(modelGrantKey{}).([]string); ok {
		route.Models = modelGrant{group: route.Models, key: grant}
	}
	if policy, ok := r.Context().Value(modelPolicyKey{}).(modelPolicy); ok {
		_, dynamic := r.Context().Value(websocketAuthorizationKey{}).(func(string, string) bool)
		if !websocketRequest || !dynamic {
			route.Models = modelIntersection{group: route.Models, credential: policy}
		}
	}
	if upgrade := r.Header.Get("Upgrade"); upgrade != "" && (r.Method != http.MethodGet || route.Path != "/v1/responses" || !strings.EqualFold(upgrade, "websocket")) {
		http.Error(w, "mag: unsupported upgrade", http.StatusBadRequest)
		return
	}
	if route.ResponsesHTTPCompat && strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		http.Error(w, "mag: Responses API compatibility mode is HTTP-only", http.StatusBadRequest)
		return
	}
	if route.Path == "/v1/responses" && r.Method == http.MethodGet && !websocketRequest && route.Models != nil {
		http.Error(w, "mag: WebSocket upgrade required", http.StatusMethodNotAllowed)
		return
	}
	generationRequest := r.Method == http.MethodPost
	chat := generationRequest && route.Path == "/v1/chat/completions"
	responses := generationRequest && route.Path == "/v1/responses"
	compact := generationRequest && route.Path == "/v1/responses/compact"
	localOperation := route.Path == "/v1/embeddings" || route.Path == "/v1/audio/transcriptions"
	if route.Local != nil && route.Path == "/v1/models" {
		h.discover(w, r, route)
		return
	}
	responsesCompat := responses && (route.ResponsesHTTPCompat || (route.GroupAPI && !isCodexRequest(r)))
	if route.Local != nil && generationRequest {
		if status := inspectLocalRequest(r, route.Models, &model, func(data []byte) {
			if observed != nil && route.Path == "/v1/embeddings" {
				observed.embeddingTexts, observed.hasEmbeddingTexts = embeddingTexts(data)
			}
		}); status != 0 {
			http.Error(w, http.StatusText(status), status)
			return
		}
	} else if chat || responsesCompat || ((route.Models != nil || h.budgets != nil) && (responses || compact)) {
		status := inspectRequest(r, route.Models, &model, responsesCompat || chat)
		if status == 0 && model == "" && (chat || responsesCompat) {
			status = http.StatusBadRequest
		}
		if status != 0 {
			if chat || responsesCompat {
				writeAPIError(w, status)
			} else {
				http.Error(w, http.StatusText(status), status)
			}
			return
		}
	}
	target := route.Target
	endpoint, local := route.Local[model]
	if route.Local != nil && !local && route.Select == nil {
		http.Error(w, "mag: unknown model", http.StatusNotFound)
		return
	}
	if (local && !endpoint.Model.Supports(route.Path)) || (!local && localOperation) {
		http.Error(w, "mag: model does not support this operation", http.StatusBadRequest)
		return
	}
	if observed != nil && (local || listedModel(route.Models, model)) {
		observed.model = model
	}
	chatCompat := chat && !local
	compat := !local && (chat || responsesCompat)
	var compatStreamRequested, chatStreamRequested, chatIncludeUsage bool
	if compat {
		if h.monitor && observed != nil {
			// The adapter removes client_metadata from the forwarded payload.
			capture = captureRequest(r)
		}
		var status int
		if chatCompat {
			// A mixed route initially preserves the encoding for a possible local destination.
			if route.Local != nil {
				status = inspectRequest(r, nil, nil, true)
			}
			if status == 0 {
				chatStreamRequested, chatIncludeUsage, status = normalizeChatCompletionsRequest(r)
			}
		} else if route.Local != nil {
			status = inspectRequest(r, nil, nil, true)
		}
		if status != 0 {
			writeAPIError(w, status)
			return
		}
		compatStreamRequested, status = normalizeResponsesHTTPRequest(r)
		if status != 0 {
			writeAPIError(w, status)
			return
		}
	}
	if generationRequest {
		if err := h.checkUsage(r.Context(), model, operation(route.Path), started); err != nil {
			status := WriteUsageError(w, err)
			if observed != nil && status == http.StatusTooManyRequests {
				observed.outcome = "denied"
			}
			return
		}
	}
	if route.DeferredWebSocket && strings.EqualFold(r.Header.Get("Upgrade"), "websocket") &&
		len(r.Header.Values("Thread-Id")) == 0 && len(r.Header.Values("Session-Id")) == 0 {
		websocketHandled = true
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
			path := route.Path
			if chatCompat {
				path = "/v1/responses"
			}
			target, status = source.Target(r.Method, path)
		}
		if status != 0 {
			if compat || status == http.StatusTooManyRequests {
				writeAPIError(w, status)
			} else {
				http.Error(w, http.StatusText(status), status)
			}
			return
		}
	}

	if observed != nil {
		observed.group, observed.subscription = subscriptionIdentity(source)
	}

	if target == nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" {
		http.Error(w, "mag: invalid provider destination", http.StatusBadGateway)
		return
	}

	if (route.Models != nil || h.record != nil || h.budgets != nil || route.BindWebSocketFrames) && websocketRequest {
		websocketHandled = true
		h.restrictedWebSocket(w, r, target, auth, source, generation, route, false)
		return
	}
	if h.monitor && observed != nil && (responses || chat) {
		session = observeSession(r)
		if capture == nil {
			capture = captureRequest(r)
		}
		monitorForwarded = true
		observed.compatMonitoring = route.ResponsesHTTPCompat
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
			if observed != nil || compat {
				pr.Out.Header.Del("Accept-Encoding")
			}
			if route.GroupAPI && route.Path == "/v1/models" {
				pr.Out.URL.RawQuery = catalogUpstreamQuery(pr.In, target)
				pr.Out.Header.Del("If-None-Match")
				pr.Out.Header.Del("If-Modified-Since")
			}
			if _, ok := pr.Out.Header["User-Agent"]; !ok {
				pr.Out.Header["User-Agent"] = nil
			}
		},
		ModifyResponse: func(response *http.Response) error {
			if route.Path != "/v1/models" && response.StatusCode == http.StatusTooManyRequests {
				notifyQuotaRejected(source, retryAfterTime(response.Header.Get("Retry-After")))
			}
			if compat && response.StatusCode != http.StatusNoContent {
				if err := prepareCompatStream(response); err != nil {
					return err
				}
			}
			if r.Method == http.MethodGet && route.Path == "/v1/models" && response.StatusCode == http.StatusOK {
				var err error
				if route.GroupAPI {
					err = formatCatalog(response, r, route)
				} else if route.Models != nil {
					err = filterCatalog(response, route.Models, nil)
				}
				if err != nil {
					return err
				}
			}
			_, tracksQuota := source.(interface{ QuotaRejected(time.Time) })
			if response.StatusCode >= 200 && response.StatusCode < 300 && ((observed != nil && route.Path != "/v1/models") || (tracksQuota && (chat || responses || compact))) {
				body = observeBody(response, observed, func() {
					if body.sse && h.accounting != nil && observed != nil {
						observed.requestedModel = model
						observed.finish(r.Context(), h.accounting, "http", "success")
					}
				})
				if tracksQuota {
					observeQuota(body, source)
				}
				response.Body = body
			}
			if compat && response.StatusCode != http.StatusNoContent {
				secrets := []string{strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), strings.TrimPrefix(auth.Get("Authorization"), "Bearer ")}
				var err error
				if chatCompat {
					err = chatCompletionsResponse(response, chatStreamRequested, chatIncludeUsage, secrets)
				} else {
					err = compatResponse(response, compatStreamRequested, secrets)
				}
				if err != nil {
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
			if response.StatusCode >= 500 {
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

func writeAPIError(w http.ResponseWriter, status int) {
	kind := "invalid_request_error"
	if status == http.StatusTooManyRequests {
		kind = "rate_limit_error"
	} else if status >= 500 {
		kind = "server_error"
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{
		"message": http.StatusText(status), "type": kind,
	}})
}

func retryAfterTime(value string) time.Time {
	if seconds, err := strconv.ParseUint(value, 10, 32); err == nil {
		return time.Now().Add(time.Duration(seconds) * time.Second)
	}
	reset, _ := http.ParseTime(value)
	return reset
}

func notifyQuotaRejected(source Source, reset time.Time) {
	if observer, ok := source.(interface{ QuotaRejected(time.Time) }); ok {
		observer.QuotaRejected(reset)
		return
	}
	notifyUnavailable(source)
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
