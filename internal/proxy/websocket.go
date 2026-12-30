package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/gorilla/websocket"
)

const deferredFrameTimeout = 5 * time.Second

func (h *handler) restrictedWebSocket(w http.ResponseWriter, r *http.Request, target *url.URL, auth http.Header, source Source, generation uint64, route Route, deferred bool) {
	models := route.Models
	observation := &wsObservation{ctx: r.Context(), record: h.record, models: models}
	if h.monitor {
		metadata := observeSession(r)
		observation.metadata = &metadata
	}
	start := time.Now()
	outcome := "error"
	accounting, _ := w.(*countedResponse)
	connected := false
	connect := func() {
		if connected {
			return
		}
		connected = true
		if h.record != nil {
			h.record(r.Context(), metrics.Event{Connection: true, Transport: "websocket", Operation: "connect", Status: http.StatusSwitchingProtocols, Outcome: "success", Duration: time.Since(start)})
		}
	}
	defer func() {
		if r.Context().Err() != nil {
			outcome = "canceled"
		}
		observation.finish(outcome)
		if h.record != nil && !connected {
			event := metrics.Event{Connection: true, Transport: "websocket", Operation: "connect", Outcome: outcome, Duration: time.Since(start)}
			if accounting != nil {
				event.Status, event.BytesOut = accounting.status, accounting.bytes
			}
			h.record(r.Context(), event)
		}
	}()
	recordFrame := func(op, outcome string, payload []byte) {
		if h.record == nil {
			return
		}
		model, _ := fieldString(payload, "model")
		requestedModel := model
		if !listedModel(models, model) {
			model = "_unknown"
		}
		h.record(r.Context(), metrics.Event{Operation: op, Model: model,
			RequestedModel: requestedModel, Started: time.Now(),
			Transport: "websocket", Outcome: outcome, BytesIn: uint64(len(payload))})
	}
	var client *websocket.Conn
	var first []byte
	var clientWrites sync.Mutex
	writeClient := func(kind int, payload []byte) error {
		clientWrites.Lock()
		defer clientWrites.Unlock()
		return client.WriteMessage(kind, payload)
	}
	checkTurn := func(payload []byte, started time.Time) (bool, error) {
		model, _ := fieldString(payload, "model")
		err := h.checkUsage(r.Context(), model, "response.create", started)
		if err == nil {
			return true, nil
		}
		failure := formatUsageError(err)
		outcome := "error"
		if failure.Status == http.StatusTooManyRequests {
			outcome = "denied"
		}
		if h.record != nil {
			h.record(r.Context(), metrics.Event{Operation: "response.create", RequestedModel: model, Started: started,
				Status: failure.Status, Transport: "websocket", Outcome: outcome, BytesIn: uint64(len(payload))})
		}
		response, err := json.Marshal(failure)
		if err != nil {
			return false, err
		}
		return false, writeClient(websocket.TextMessage, response)
	}
	identity := frameIdentity{thread: r.Header.Get("Thread-Id"), session: r.Header.Get("Session-Id")}
	var queued <-chan webSocketMessage
	var relayReady chan struct{}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	if deferred {
		if len(websocket.Subprotocols(r)) != 0 {
			http.Error(w, "mag: unsupported deferred upgrade subprotocol", http.StatusBadRequest)
			return
		}
		if r.Context().Err() != nil {
			return
		}
		var err error
		client, err = upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		connect()
		defer client.Close()
		stop := context.AfterFunc(r.Context(), func() { _ = client.Close() })
		defer stop()
		client.SetReadLimit(maxPayload)
		_ = client.SetReadDeadline(time.Now().Add(deferredFrameTimeout))
		kind, payload, err := client.ReadMessage()
		if err != nil {
			return
		}
		_ = client.SetReadDeadline(time.Time{})
		typ, valid := fieldString(payload, "type")
		identity, err = readFrameIdentity(payload)
		if kind != websocket.TextMessage || !valid || typ != "response.create" || err != nil ||
			(!route.GroupAPI && identity.thread == "" && identity.session == "") || !allowsFrameModel(payload, models) || !authorizedFrame(r, payload) {
			recordFrame("response.create", "denied", payload)
			closeWebSocketPolicy(client, "invalid initial response.create")
			return
		}
		started := time.Now()
		if allowed, _ := checkTurn(payload, started); !allowed {
			return
		}
		if !observation.start(payload, started) {
			return
		}
		selectionHeaders := r.Header.Clone()
		selectionHeaders.Set("Thread-Id", identity.thread)
		selectionHeaders.Set("Session-Id", identity.session)
		requestCtx, cancelRequest := context.WithCancel(r.Context())
		defer cancelRequest()
		r = r.WithContext(requestCtx)
		relayReady = make(chan struct{})
		pending := make(chan webSocketMessage, 1)
		readerDone := make(chan struct{})
		go readDeferredWebSocket(requestCtx, client, pending, relayReady, readerDone, cancelRequest)
		defer func() {
			cancelRequest()
			_ = client.Close()
			<-readerDone
		}()
		queued = pending

		ctx, cancel := context.WithTimeout(requestCtx, deferredFrameTimeout)
		stopDeadline := context.AfterFunc(ctx, func() {
			if ctx.Err() == context.DeadlineExceeded {
				_ = client.Close()
			}
		})
		var status int
		source, auth, generation, status = authorizeRoute(ctx, route, selectionHeaders)
		stopDeadline()
		expired := ctx.Err() != nil
		cancel()
		if expired {
			return
		}
		if status != 0 {
			closeWebSocketPolicy(client, http.StatusText(status))
			return
		}

		first = payload
	}
	observation.group, observation.subscription = subscriptionIdentity(source)
	for _, pending := range observation.pending {
		pending.group, pending.subscription = observation.group, observation.subscription
	}
	if r.Context().Err() != nil {
		return
	}
	destination := *target
	if destination.Scheme == "https" {
		destination.Scheme = "wss"
	} else {
		destination.Scheme = "ws"
	}
	destination.RawQuery = r.URL.RawQuery
	headers := r.Header.Clone()
	for name := range headers {
		lower := strings.ToLower(name)
		if lower == "authorization" || lower == "x-api-key" || lower == "proxy-authorization" || lower == "cookie" || lower == "forwarded" || lower == "x-real-ip" || strings.HasPrefix(lower, "x-forwarded-") || strings.HasPrefix(lower, "x-mag-") || lower == "chatgpt-account-id" || lower == "connection" || lower == "upgrade" || strings.HasPrefix(lower, "sec-websocket-") {
			headers.Del(name)
		}
	}
	for name, values := range auth {
		headers[name] = append([]string(nil), values...)
	}
	dialer := websocket.Dialer{Proxy: http.ProxyFromEnvironment, HandshakeTimeout: 10 * time.Second, Subprotocols: websocket.Subprotocols(r)}
	requestCtx := r.Context()
	var waitForDialClose func()
	dialer.NetDialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		// Gorilla's timeout context ends even on a successful upgrade.
		// The raw socket must instead follow the request during and after negotiation.
		closed := make(chan struct{})
		stop := context.AfterFunc(requestCtx, func() {
			_ = conn.Close()
			close(closed)
		})
		waitForDialClose = func() {
			if !stop() {
				<-closed
			}
		}
		return conn, nil
	}
	upstream, response, err := dialer.DialContext(requestCtx, destination.String(), headers)
	if waitForDialClose != nil {
		defer waitForDialClose()
	}
	if err != nil {
		if response != nil {
			defer response.Body.Close()
			if response.StatusCode == http.StatusTooManyRequests {
				notifyQuotaRejected(source, retryAfterTime(response.Header.Get("Retry-After")))
			} else if response.StatusCode >= 500 {
				notifyUnavailable(source)
			}
			if response.StatusCode == http.StatusUnauthorized {
				source.Invalidate(generation)
			}
			if deferred {
				closeWebSocketPolicy(client, "upstream upgrade refused")
				return
			}
			for name, values := range response.Header {
				if !strings.EqualFold(name, "Set-Cookie") && !strings.EqualFold(name, "Connection") && !strings.EqualFold(name, "Upgrade") {
					for _, value := range values {
						w.Header().Add(name, value)
					}
				}
			}
			w.WriteHeader(response.StatusCode)
			_, _ = io.Copy(w, response.Body)
			return
		}
		if r.Context().Err() != nil {
			return
		}
		notifyUnavailable(source)
		if deferred {
			closeWebSocketPolicy(client, "upstream unavailable")
			return
		}
		http.Error(w, "mag: upstream unavailable", http.StatusBadGateway)
		return
	}
	defer upstream.Close()
	if r.Context().Err() != nil {
		return
	}
	if client == nil {
		if protocol := upstream.Subprotocol(); protocol != "" {
			upgrader.Subprotocols = []string{protocol}
		}
		client, err = upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
	}
	connect()
	defer client.Close()
	stopClose := context.AfterFunc(r.Context(), func() {
		_ = client.Close()
		_ = upstream.Close()
	})
	defer stopClose()
	client.SetReadLimit(maxPayload)
	if first != nil {
		_ = upstream.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if err := upstream.WriteMessage(websocket.TextMessage, first); err != nil {
			return
		}
		_ = upstream.SetWriteDeadline(time.Time{})
		close(relayReady)
	}
	// Control writes are safe concurrently with the one data writer per connection.
	relayControls := func(from, to *websocket.Conn) {
		from.SetPingHandler(func(data string) error {
			return to.WriteControl(websocket.PingMessage, []byte(data), time.Now().Add(time.Second))
		})
		from.SetPongHandler(func(data string) error {
			return to.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(time.Second))
		})
		from.SetCloseHandler(func(code int, text string) error {
			return to.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, text), time.Now().Add(time.Second))
		})
	}
	if !deferred {
		relayControls(client, upstream)
		relayControls(upstream, client)
	} else {
		// Deferred connections handle heartbeat traffic on each leg. Preserve the
		// provider's close status without modifying the active downstream reader.
		acknowledge := upstream.CloseHandler()
		upstream.SetCloseHandler(func(code int, text string) error {
			defer acknowledge(code, text)
			return client.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, text), time.Now().Add(time.Second))
		})
	}
	done := make(chan struct{})
	var upstreamStopped atomic.Bool
	go func() {
		defer close(done)
		defer client.Close()
		for {
			kind, payload, err := upstream.ReadMessage()
			if err != nil {
				upstreamStopped.Store(true)
				return
			}
			if kind == websocket.TextMessage {
				if isWebSocketQuotaError(payload) {
					notifyQuotaRejected(source, time.Time{})
				}
				observation.observe(payload)
			}
			if err := writeClient(kind, payload); err != nil {
				return
			}
		}
	}()
	for {
		var message webSocketMessage
		if queued == nil {
			kind, payload, err := client.ReadMessage()
			if err != nil {
				break
			}
			message = webSocketMessage{kind, payload}
		} else {
			select {
			case <-r.Context().Done():
			case message = <-queued:
			}
			if r.Context().Err() != nil {
				break
			}
		}
		kind, payload := message.kind, message.payload
		started := time.Now()
		if kind != websocket.TextMessage && (models != nil || deferred) {
			recordFrame("unknown", "denied", payload)
			_ = client.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "unsupported message"), time.Now().Add(time.Second))
			break
		}
		typ, ok := "", false
		if kind == websocket.TextMessage {
			typ, ok = fieldString(payload, "type")
		}
		if !ok && (models != nil || deferred) {
			recordFrame("unknown", "denied", payload)
			_ = client.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "invalid message"), time.Now().Add(time.Second))
			break
		}
		if models != nil && typ != "response.create" && typ != "response.cancel" {
			recordFrame("unknown", "denied", payload)
			closeWebSocketPolicy(client, "unsupported event type")
			break
		}
		if !authorizedFrame(r, payload) {
			if typ == "response.create" || typ == "response.cancel" {
				recordFrame(typ, "denied", payload)
			}
			closeWebSocketPolicy(client, "credential denied")
			break
		}
		if typ == "response.create" {
			if !allowsFrameModel(payload, models) {
				recordFrame("response.create", "denied", payload)
				_ = client.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "model denied"), time.Now().Add(time.Second))
				break
			}
			if quota, ok := source.(interface{ AllowTurn(context.Context) bool }); ok && !quota.AllowTurn(r.Context()) {
				recordFrame("response.create", "denied", payload)
				closeWebSocketPolicy(client, "subscription quota reached")
				break
			}
			allowed, err := checkTurn(payload, started)
			if err != nil {
				break
			}
			if !allowed {
				continue
			}
		}
		if (deferred || route.BindWebSocketFrames) && typ == "response.create" {
			next, err := readFrameIdentity(payload)
			if err != nil || (next.thread != "" && identity.thread != "" && next.thread != identity.thread) ||
				(next.session != "" && identity.session != "" && next.session != identity.session) {
				recordFrame("response.create", "denied", payload)
				closeWebSocketPolicy(client, "conflicting conversation identity")
				break
			}
			if next.thread == "" {
				next.thread = identity.thread
			}
			if next.session == "" {
				next.session = identity.session
			}
			if next != identity {
				if deferred {
					recordFrame("response.create", "denied", payload)
					closeWebSocketPolicy(client, "conflicting conversation identity")
					break
				}
				// Bind against the account used for the established upstream socket.
				// A replacement account must not inherit the conversation.
				headers := r.Header.Clone()
				headers.Set("Thread-Id", next.thread)
				headers.Set("Session-Id", next.session)
				headers.Set("Chatgpt-Account-Id", auth.Get("Chatgpt-Account-Id"))
				ctx, cancel := context.WithTimeout(r.Context(), deferredFrameTimeout)
				_, status := route.Select(ctx, headers)
				cancel()
				if status != 0 {
					closeWebSocketPolicy(client, http.StatusText(status))
					break
				}
				identity = next
			}
		}
		if typ == "response.create" && !observation.start(payload, started) {
			recordFrame("response.create", "denied", payload)
			closeWebSocketPolicy(client, "too many pending turns")
			break
		}
		err := upstream.WriteMessage(kind, payload)
		if typ == "response.cancel" {
			outcome := "success"
			if err != nil {
				outcome = "error"
			}
			recordFrame("response.cancel", outcome, payload)
		}
		if err != nil {
			break
		}
	}
	if !upstreamStopped.Load() {
		outcome = "canceled"
	}
	_ = upstream.Close()
	_ = client.Close()
	<-done
}

func isWebSocketQuotaError(payload []byte) bool {
	if kind, ok := fieldString(payload, "type"); !ok || (kind != "error" && kind != "response.failed") {
		return false
	}
	type quotaError struct {
		Code string `json:"code"`
	}
	var event struct {
		Status   int        `json:"status"`
		Error    quotaError `json:"error"`
		Response struct {
			Error quotaError `json:"error"`
		} `json:"response"`
	}
	if json.Unmarshal(payload, &event) != nil {
		return false
	}
	if event.Status == http.StatusTooManyRequests {
		return true
	}
	for _, issue := range []quotaError{event.Error, event.Response.Error} {
		switch issue.Code {
		case "usage_limit_reached", "rate_limit_exceeded", "insufficient_quota":
			return true
		}
	}
	return false
}

type webSocketMessage struct {
	kind    int
	payload []byte
}

// readDeferredWebSocket owns reads after the first frame, including while
// selection and negotiation are in progress. One queued message allows a
// follow-up without giving an idle preselection connection an unbounded queue.
func readDeferredWebSocket(ctx context.Context, client *websocket.Conn, queued chan<- webSocketMessage, ready <-chan struct{}, done chan<- struct{}, cancel context.CancelFunc) {
	defer close(done)
	defer cancel()
	for {
		kind, payload, err := client.ReadMessage()
		if err != nil {
			return
		}
		message := webSocketMessage{kind, payload}
		select {
		case queued <- message:
			continue
		default:
		}
		select {
		case <-ctx.Done():
			return
		case <-ready:
		default:
			closeWebSocketPolicy(client, "too many messages before upstream connection")
			return
		}
		select {
		case queued <- message:
		case <-ctx.Done():
			return
		}
	}
}

func closeWebSocketPolicy(client *websocket.Conn, text string) {
	_ = client.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, text), time.Now().Add(time.Second))
}

func allowsFrameModel(payload []byte, models modelPolicy) bool {
	if models == nil {
		return true
	}
	model, valid := fieldString(payload, "model")
	return valid && model != "" && models.Allows(model)
}

type frameIdentity struct{ thread, session string }

func readFrameIdentity(payload []byte) (frameIdentity, error) {
	// The message type check validates the outer object and trailing bytes.
	dec := json.NewDecoder(bytes.NewReader(payload))
	if _, err := dec.Token(); err != nil {
		return frameIdentity{}, err
	}
	var metadata json.RawMessage
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return frameIdentity{}, err
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return frameIdentity{}, err
		}
		if key == "client_metadata" {
			if metadata != nil {
				return frameIdentity{}, errFrameIdentity
			}
			metadata = raw
		}
	}
	if metadata == nil {
		return frameIdentity{}, nil
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(metadata, &fields) != nil || fields == nil {
		return frameIdentity{}, errFrameIdentity
	}
	var id frameIdentity
	for key, dst := range map[string]*string{"thread_id": &id.thread, "session_id": &id.session} {
		if _, exists := fields[key]; !exists {
			continue
		}
		value, ok := fieldString(metadata, key)
		if !ok || strings.TrimSpace(value) != value || value == "" || len(value) > 1024 {
			return frameIdentity{}, errFrameIdentity
		}
		*dst = value
	}
	return id, nil
}

var errFrameIdentity = errors.New("invalid conversation metadata")
