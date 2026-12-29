// Package router selects subscriptions for configured groups.
package router

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/d1ys3nk0/mag/internal/affinity"
	"github.com/d1ys3nk0/mag/internal/balancer"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/provider"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

type Router struct {
	cfg                *config.Config
	reg                *subscription.Registry
	bindings           *affinity.Store
	mu                 sync.Mutex
	next               *balancer.RoundRobin
	health             map[string]time.Time
	credentialMu       sync.RWMutex
	credentialsStopped bool
}

func New(cfg *config.Config, reg *subscription.Registry) *Router {
	return &Router{cfg: cfg, reg: reg, bindings: affinity.New(reg.Root), next: balancer.New(), health: map[string]time.Time{}}
}

// Revoke permanently excludes a subscription until the server restarts.
func (r *Router) Revoke(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.markFailure(name, provider.ErrReauthenticate)
}

// StopCredentials fences new request-driven operations and joins active ones.
func (r *Router) StopCredentials() {
	r.credentialMu.Lock()
	r.credentialsStopped = true
	r.credentialMu.Unlock()
}
func (r *Router) authorize(ctx context.Context, c provider.Client) (http.Header, uint64, error) {
	r.credentialMu.RLock()
	defer r.credentialMu.RUnlock()
	if r.credentialsStopped {
		return nil, 0, context.Canceled
	}
	return c.Authorization(ctx)
}
func (r *Router) status(ctx context.Context, c provider.Client) (provider.Status, error) {
	r.credentialMu.RLock()
	defer r.credentialMu.RUnlock()
	if r.credentialsStopped {
		return provider.Status{}, context.Canceled
	}
	return c.Status(ctx)
}
func (r *Router) Resolve(method, path string) (proxy.Route, int) {
	group, normalized, explicit := groupPath(path)
	g, ok := r.cfg.Groups[group]
	if explicit && ok && len(g.Upstreams) > 0 {
		return r.upstreamRoute(group, g, method, normalized)
	}
	if !explicit || !ok || len(g.Subscriptions) == 0 {
		return proxy.Route{}, http.StatusNotFound
	}
	first := r.reg.Subscriptions[g.Subscriptions[0]]
	if first == nil || first.Client == nil {
		return proxy.Route{}, http.StatusServiceUnavailable
	}
	target, code := first.Client.Target(method, normalized)
	if code != 0 {
		return proxy.Route{}, code
	}
	route := proxy.Route{
		ResponsesHTTPCompat: g.UsesResponsesHTTPCompat(),
		Path:                normalized,
		Target:              target,
		DeferredWebSocket:   len(g.Subscriptions) > 1,
		BindWebSocketFrames: len(g.Subscriptions) == 1,
		Select: func(ctx context.Context, h http.Header) (proxy.Source, int) {
			return r.selectSource(ctx, group, g, normalized, h)
		},
	}
	if g.Models != nil {
		route.Models = g.Models
	}
	return route, 0
}
func (r *Router) selectSource(ctx context.Context, group string, g config.Group, path string, h http.Header) (proxy.Source, int) {
	if !r.lockSelection(ctx) {
		return nil, http.StatusServiceUnavailable
	}
	defer r.mu.Unlock()
	if ctx.Err() != nil {
		return nil, http.StatusServiceUnavailable
	}
	thread, session := "", ""
	if path != "/v1/models" {
		for _, item := range []struct {
			name string
			out  *string
		}{{"thread-id", &thread}, {"session-id", &session}} {
			values := h.Values(item.name)
			if len(values) > 1 {
				return nil, http.StatusBadRequest
			}
			if len(values) == 1 {
				*item.out = values[0]
			}
		}
		if thread == "" && session == "" && len(g.Subscriptions) > 1 {
			return nil, http.StatusBadRequest
		}
	}
	if thread == "" && session == "" {
		s, _, code := r.pick(ctx, group, g, path, h)
		return s, code
	}
	var selected proxy.Source
	status := 0
	chooseBinding := func(existing *affinity.Binding) (affinity.Binding, error) {
		if existing != nil {
			if values := h.Values("Chatgpt-Account-Id"); len(values) > 0 && (len(values) != 1 || values[0] != existing.Account) {
				status = http.StatusBadRequest
				return affinity.Binding{}, errors.New("conflicting account")
			}
			selected, status = r.bound(ctx, g, *existing)
			if status != 0 {
				return affinity.Binding{}, errors.New("bound subscription unavailable")
			}
			return *existing, nil
		}
		var b affinity.Binding
		selected, b, status = r.pick(ctx, group, g, path, h)
		if status != 0 {
			return affinity.Binding{}, errors.New("subscription unavailable")
		}
		return b, nil
	}
	key := AuthenticatedKey(ctx)
	var err error
	switch {
	case key.Service && key.LegacyGroup != "":
		_, err = r.bindings.ReconcileContext(ctx, key.LegacyGroup, thread, session, chooseBinding)
	case key.OwnerID != "":
		_, err = r.bindings.ReconcileOwner(ctx, group, key.OwnerID, thread, session, chooseBinding)
	case key.ID != "":
		_, err = r.bindings.ReconcileOwner(ctx, group, "legacy:"+key.ID, thread, session, chooseBinding)
	default:
		_, err = r.bindings.ReconcileContext(ctx, group, thread, session, chooseBinding)
	}
	if err != nil {
		if status != 0 {
			return nil, status
		}
		if errors.Is(err, affinity.ErrConflict) {
			return nil, http.StatusConflict
		}
		return nil, http.StatusServiceUnavailable
	}
	return selected, 0
}

func (r *Router) lockSelection(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	if r.mu.TryLock() {
		return true
	}
	retry := time.NewTicker(10 * time.Millisecond)
	defer retry.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-retry.C:
			if r.mu.TryLock() {
				return true
			}
		}
	}
}

func (r *Router) pick(ctx context.Context, group string, g config.Group, path string, h http.Header) (proxy.Source, affinity.Binding, int) {
	start := 0
	if path != "/v1/models" {
		start = r.next.Start(group, len(g.Subscriptions))
	}
	for n := 0; n < len(g.Subscriptions); n++ {
		if ctx.Err() != nil {
			return nil, affinity.Binding{}, http.StatusServiceUnavailable
		}
		index := (start + n) % len(g.Subscriptions)
		name := g.Subscriptions[index]
		s := r.reg.Subscriptions[name]
		if s == nil || s.Client == nil || !r.available(ctx, name, s.Client) {
			continue
		}
		headers, _, err := r.authorize(ctx, s.Client)
		if err != nil {
			if ctx.Err() != nil {
				return nil, affinity.Binding{}, http.StatusServiceUnavailable
			}
			r.markFailure(name, err)
			continue
		}
		account := headers.Get("Chatgpt-Account-Id")
		if account == "" {
			continue
		}
		if values := h.Values("Chatgpt-Account-Id"); len(values) > 0 && (len(values) != 1 || values[0] != account) {
			return nil, affinity.Binding{}, http.StatusBadRequest
		}
		if path != "/v1/models" {
			r.next.Selected(group, index, len(g.Subscriptions))
		}
		return &source{Client: s.Client, router: r, name: name}, affinity.Binding{Subscription: name, Account: account}, 0
	}
	return nil, affinity.Binding{}, http.StatusServiceUnavailable
}

func (r *Router) bound(ctx context.Context, g config.Group, b affinity.Binding) (proxy.Source, int) {
	present := false
	for _, name := range g.Subscriptions {
		if name == b.Subscription {
			present = true
			break
		}
	}
	if !present {
		return nil, http.StatusConflict
	}
	s := r.reg.Subscriptions[b.Subscription]
	if s == nil || s.Client == nil {
		return nil, http.StatusConflict
	}
	if !r.available(ctx, b.Subscription, s.Client) {
		return nil, http.StatusServiceUnavailable
	}
	h, _, err := r.authorize(ctx, s.Client)
	if err != nil {
		if ctx.Err() == nil {
			r.markFailure(b.Subscription, err)
		}
		return nil, http.StatusServiceUnavailable
	}
	if h.Get("Chatgpt-Account-Id") != b.Account {
		return nil, http.StatusConflict
	}
	return &source{Client: s.Client, router: r, name: b.Subscription}, 0
}
func (r *Router) available(ctx context.Context, name string, c provider.Client) bool {
	until, unhealthy := r.health[name]
	if !unhealthy {
		return true
	}
	if time.Now().Before(until) {
		return false
	}
	if _, err := r.status(ctx, c); err != nil {
		if ctx.Err() == nil {
			r.markFailure(name, err)
		}
		return false
	}
	delete(r.health, name)
	return true
}

var permanentlyUnavailable = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)

func (r *Router) markFailure(name string, err error) {
	if errors.Is(err, provider.ErrReauthenticate) {
		r.health[name] = permanentlyUnavailable
		return
	}
	if r.health[name].Equal(permanentlyUnavailable) {
		return
	}
	r.health[name] = time.Now().Add(5 * time.Second)
}

type source struct {
	provider.Client
	router *Router
	name   string
}

func (s *source) Authorization(ctx context.Context) (http.Header, uint64, error) {
	h, g, err := s.router.authorize(ctx, s.Client)
	if err != nil && ctx.Err() == nil {
		s.router.mu.Lock()
		if ctx.Err() == nil {
			s.router.markFailure(s.name, err)
		}
		s.router.mu.Unlock()
	}
	return h, g, err
}
func (s *source) Invalidate(g uint64) {
	s.router.credentialMu.RLock()
	if !s.router.credentialsStopped {
		s.Client.Invalidate(g)
	}
	s.router.credentialMu.RUnlock()
	s.router.mu.Lock()
	s.router.markFailure(s.name, nil)
	s.router.mu.Unlock()
}

// Unavailable records a transient upstream failure without retrying the request.
func (s *source) Unavailable() {
	s.router.mu.Lock()
	s.router.markFailure(s.name, nil)
	s.router.mu.Unlock()
}
