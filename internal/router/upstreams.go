package router

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/proxy"
)

// Mixed groups require a literal allowlist. Only the remaining explicitly
// permitted IDs can use the subscription pool. Local turns never bind it.
func (r *Router) upstreamRoute(group string, g config.Group, method, path string) (proxy.Route, int) {
	switch path {
	case "/v1/models":
		if method != http.MethodGet {
			return proxy.Route{}, http.StatusMethodNotAllowed
		}
	case "/v1/responses", "/v1/responses/compact", "/v1/chat/completions", "/v1/embeddings", "/v1/audio/transcriptions":
		if method != http.MethodPost {
			return proxy.Route{}, http.StatusMethodNotAllowed
		}
	default:
		return proxy.Route{}, http.StatusNotFound
	}
	route := proxy.Route{
		GroupAPI: true, Path: path, Models: g.Models, Local: make(map[string]proxy.Endpoint),
		DisableResponsesLiteFor: g.DisableResponsesLiteFor,
	}
	for _, name := range g.Upstreams {
		up := r.cfg.Upstreams[name]
		base, err := url.Parse(up.BaseURL)
		if err != nil {
			return proxy.Route{}, http.StatusServiceUnavailable
		}
		target := base.JoinPath(strings.TrimPrefix(path, "/v1/"))
		for id, m := range up.Models {
			if g.Models.Allows(id) {
				route.Local[id] = proxy.Endpoint{Target: target, Token: r.reg.UpstreamTokens[name], Unauthenticated: up.Unauthenticated, Model: m}
			}
		}
	}
	if len(g.Subscriptions) > 0 {
		route.Select = func(ctx context.Context, h http.Header) (proxy.Source, int) {
			return r.selectSource(ctx, group, g, path, h)
		}
	}
	return route, 0
}
