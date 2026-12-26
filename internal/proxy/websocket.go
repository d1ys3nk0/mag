package proxy

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

func (h *handler) restrictedWebSocket(w http.ResponseWriter, r *http.Request, target *url.URL, auth http.Header, source Source, generation uint64, models modelPolicy) {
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
			if response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 {
				notifyUnavailable(source)
			}
			if response.StatusCode == http.StatusUnauthorized {
				source.Invalidate(generation)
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
		http.Error(w, "mag: upstream unavailable", http.StatusBadGateway)
		return
	}
	defer upstream.Close()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	if protocol := upstream.Subprotocol(); protocol != "" {
		upgrader.Subprotocols = []string{protocol}
	}
	client, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer client.Close()
	stopClose := context.AfterFunc(r.Context(), func() {
		_ = client.Close()
		_ = upstream.Close()
	})
	defer stopClose()
	client.SetReadLimit(maxPayload)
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
	relayControls(client, upstream)
	relayControls(upstream, client)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer client.Close()
		for {
			kind, payload, err := upstream.ReadMessage()
			if err != nil {
				return
			}
			if err := client.WriteMessage(kind, payload); err != nil {
				return
			}
		}
	}()
	for {
		kind, payload, err := client.ReadMessage()
		if err != nil {
			break
		}
		if kind != websocket.TextMessage {
			_ = client.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "unsupported message"), time.Now().Add(time.Second))
			break
		}
		typ, ok := fieldString(payload, "type")
		if !ok {
			_ = client.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "invalid message"), time.Now().Add(time.Second))
			break
		}
		if typ == "response.create" {
			model, valid := fieldString(payload, "model")
			if !valid || model == "" || !models.Allows(model) {
				_ = client.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "model denied"), time.Now().Add(time.Second))
				break
			}
		}
		if err := upstream.WriteMessage(kind, payload); err != nil {
			break
		}
	}
	_ = upstream.Close()
	_ = client.Close()
	<-done
}
