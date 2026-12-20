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
	source    Source
	key       string
	transport *http.Transport
}

// New creates a proxy. A non-empty key requires incoming bearer authentication.
func New(source Source, key string) http.Handler {
	return &handler{source: source, key: key, transport: &http.Transport{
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
		http.Error(w, "stp: unauthorized", http.StatusUnauthorized)
		return
	}
	// Absolute-form requests and ambiguous encodings are never interpreted as destinations.
	if r.URL.IsAbs() || r.URL.Host != "" || r.URL.RawPath != "" || strings.Contains(r.URL.Path, "//") || strings.Contains(r.URL.Path, "\\") {
		http.Error(w, "stp: invalid request target", http.StatusBadRequest)
		return
	}
	if _, err := url.QueryUnescape(r.URL.RawQuery); err != nil {
		http.Error(w, "stp: invalid query", http.StatusBadRequest)
		return
	}
	if upgrade := r.Header.Get("Upgrade"); upgrade != "" && (r.Method != http.MethodGet || r.URL.Path != "/v1/responses" || !strings.EqualFold(upgrade, "websocket")) {
		http.Error(w, "stp: unsupported upgrade", http.StatusBadRequest)
		return
	}
	target, code := h.source.Target(r.Method, r.URL.Path)
	if code != 0 {
		http.Error(w, http.StatusText(code), code)
		return
	}
	if target == nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" {
		http.Error(w, "stp: invalid provider destination", http.StatusBadGateway)
		return
	}
	auth, generation, err := h.source.Authorization(r.Context())
	if err != nil {
		http.Error(w, "stp: authorization unavailable", http.StatusServiceUnavailable)
		return
	}
	if len(auth.Values("Authorization")) != 1 || auth.Get("Authorization") == "" {
		http.Error(w, "stp: authorization unavailable", http.StatusServiceUnavailable)
		return
	}
	if requested := r.Header.Values("Chatgpt-Account-Id"); len(requested) > 0 {
		if len(requested) != 1 || requested[0] != auth.Get("Chatgpt-Account-Id") {
			http.Error(w, "stp: conflicting account", http.StatusBadRequest)
			return
		}
	}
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
				if lower == "authorization" || lower == "x-api-key" || lower == "proxy-authorization" || lower == "cookie" || lower == "forwarded" || lower == "x-real-ip" || strings.HasPrefix(lower, "x-forwarded-") || strings.HasPrefix(lower, "x-stp-") || lower == "chatgpt-account-id" {
					pr.Out.Header.Del(name)
				}
			}
			for name, values := range auth {
				pr.Out.Header[name] = append([]string(nil), values...)
			}
			if _, ok := pr.Out.Header["User-Agent"]; !ok {
				pr.Out.Header["User-Agent"] = nil
			}
		},
		ModifyResponse: func(response *http.Response) error {
			response.Header.Del("Set-Cookie")
			response.Trailer.Del("Set-Cookie")
			if response.StatusCode != http.StatusSwitchingProtocols {
				response.Body = &filteredTrailers{ReadCloser: response.Body, trailer: response.Trailer}
			}
			if response.StatusCode == http.StatusUnauthorized {
				h.source.Invalidate(generation)
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() != nil {
				return
			}
			var timeout net.Error
			if errors.As(err, &timeout) && timeout.Timeout() {
				http.Error(w, "stp: upstream timeout", http.StatusGatewayTimeout)
				return
			}
			http.Error(w, "stp: upstream unavailable", http.StatusBadGateway)
		},
	}
	p.ServeHTTP(w, r)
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
