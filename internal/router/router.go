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
	"github.com/d1ys3nk0/mag/internal/usage"
)

type Router struct {
	cfg                 *config.Config
	reg                 *subscription.Registry
	bindings            *affinity.Store
	mu                  sync.Mutex
	next                *balancer.RoundRobin
	health              map[string]time.Time
	quota               map[string]quotaObservation
	credentialMu        sync.RWMutex
	credentialsStopped  bool
	rejectionCounts     map[rejectionKey]uint64
	reassignmentCounts  map[reassignmentKey]uint64
	authorizationDenied func(context.Context, usage.Subject, string, string)
}

func New(cfg *config.Config, reg *subscription.Registry) *Router {
	bindings := affinity.New(reg.Root)
	if reg.Store != nil {
		bindings = affinity.FromStore(reg.Store)
	}
	return &Router{cfg: cfg, reg: reg, bindings: bindings, next: balancer.New(), health: map[string]time.Time{}, quota: map[string]quotaObservation{}, rejectionCounts: map[rejectionKey]uint64{}, reassignmentCounts: map[reassignmentKey]uint64{}}
}

// Revoke records a rejected subscription. Database-backed clients can recover after a new login.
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
	targetPath := normalized
	if method == http.MethodPost && normalized == "/v1/chat/completions" {
		targetPath = "/v1/responses"
	}
	target, code := first.Client.Target(method, targetPath)
	if code != 0 {
		return proxy.Route{}, code
	}
	route := proxy.Route{
		GroupAPI:                true,
		ResponsesHTTPCompat:     g.UsesResponsesHTTPCompat(),
		DisableResponsesLiteFor: g.DisableResponsesLiteFor,
		Path:                    normalized,
		Target:                  target,
		DeferredWebSocket:       len(g.Subscriptions) > 1,
		BindWebSocketFrames:     len(g.Subscriptions) == 1,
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
	}
	key := AuthenticatedKey(ctx)
	if path == "/v1/models" || (thread == "" && session == "" && key.ID == "") {
		selected, _, code := r.pick(ctx, group, g, path, h, func(name string) (routeMember, bool) {
			return r.inspectMember(ctx, name, g, path, false), true
		})
		return selected, code
	}

	// Resolve affinity atomically. If the callback needs to inspect a member,
	// release the transaction first: quota and OAuth access state themselves.
	members := make(map[string]routeMember, len(g.Subscriptions))
	for ctx.Err() == nil {
		missing := ""
		selected, status := r.selectWithAffinity(ctx, group, g, path, thread, session, h, func(name string) (routeMember, bool) {
			member, found := members[name]
			if !found {
				missing = name
			}
			return member, found
		})
		if missing == "" {
			return selected, status
		}
		members[missing] = r.inspectMember(ctx, missing, g, path, true)
	}
	return nil, http.StatusServiceUnavailable
}

func (r *Router) selectWithAffinity(ctx context.Context, group string, g config.Group, path, thread, session string, h http.Header, lookup func(string) (routeMember, bool)) (proxy.Source, int) {
	key := AuthenticatedKey(ctx)
	if thread == "" && session == "" {
		var rejectedBinding *affinity.Binding
		var previous *affinity.Binding
		var selected proxy.Source
		status := 0
		_, generation, err := r.bindings.ReconcileKeyState(ctx, group, key.ID, func(existing *affinity.Binding, pending bool) (affinity.Binding, error) {
			if existing != nil {
				b := *existing
				previous = &b
			}
			if existing != nil && !pending {
				if values := h.Values("Chatgpt-Account-Id"); len(values) > 0 && (len(values) != 1 || values[0] != existing.Account) {
					status = http.StatusBadRequest
					return affinity.Binding{}, errors.New("conflicting account")
				}
				selected, status = r.bound(group, g, *existing, lookup)
				if status == http.StatusTooManyRequests {
					r.rejectionCounts[rejectionKey{group, existing.Subscription, "policy"}]++
				}
				if status == http.StatusTooManyRequests {
					b := *existing
					rejectedBinding = &b
				}
				if status != 0 && status != http.StatusConflict {
					return affinity.Binding{}, errors.New("bound subscription unavailable")
				}
				if status == 0 {
					selected.(*source).key = key.ID
					selected.(*source).keyGroup = group
					selected.(*source).binding = *existing
					return *existing, nil
				}
			}
			var b affinity.Binding
			selected, b, status = r.pick(ctx, group, g, path, h, lookup)
			if status != 0 {
				return affinity.Binding{}, errors.New("subscription unavailable")
			}
			selected.(*source).key = key.ID
			selected.(*source).keyGroup = group
			selected.(*source).binding = b
			return b, nil
		})
		if rejectedBinding != nil {
			// A failed selection has not changed the existing generation.
			if markErr := r.bindings.RejectKey(ctx, group, key.ID, *rejectedBinding, generation); markErr != nil {
				return nil, http.StatusServiceUnavailable
			}
		}
		if err != nil {
			if status != 0 {
				return nil, status
			}
			return nil, http.StatusServiceUnavailable
		}
		if previous != nil && previous.Subscription != selected.(*source).name {
			r.reassignmentCounts[reassignmentKey{group, previous.Subscription, selected.(*source).name}]++
		}
		selected.(*source).generation = generation
		return selected, 0
	}
	var selected proxy.Source
	status := 0
	chooseBinding := func(existing *affinity.Binding) (affinity.Binding, error) {
		if existing != nil {
			if values := h.Values("Chatgpt-Account-Id"); len(values) > 0 && (len(values) != 1 || values[0] != existing.Account) {
				status = http.StatusBadRequest
				return affinity.Binding{}, errors.New("conflicting account")
			}
			selected, status = r.bound(group, g, *existing, lookup)
			if status == http.StatusTooManyRequests {
				r.rejectionCounts[rejectionKey{group, existing.Subscription, "policy"}]++
			}
			if status != 0 {
				return affinity.Binding{}, errors.New("bound subscription unavailable")
			}
			return *existing, nil
		}
		var b affinity.Binding
		selected, b, status = r.pick(ctx, group, g, path, h, lookup)
		if status != 0 {
			return affinity.Binding{}, errors.New("subscription unavailable")
		}
		return b, nil
	}
	var err error
	switch {
	case key.Service && key.LegacyGroup != "":
		_, err = r.bindings.ReconcileContext(ctx, key.LegacyGroup, thread, session, chooseBinding)
	case key.UserID() != "":
		_, err = r.bindings.ReconcileOwner(ctx, group, key.UserID(), thread, session, chooseBinding)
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

type routeMember struct {
	account string
	quota   int
}

func (r *Router) inspectMember(ctx context.Context, name string, g config.Group, path string, allowExisting bool) routeMember {
	s := r.reg.Subscriptions[name]
	if s == nil || s.Client == nil || !r.available(ctx, name, s.Client) {
		return routeMember{}
	}
	var member routeMember
	if path != "/v1/models" {
		member.quota = r.quotaLevel(ctx, name, s.Client, g)
		if member.quota >= 2 || (member.quota == 1 && !allowExisting) {
			return member
		}
	}
	headers, _, err := r.authorize(ctx, s.Client)
	if err != nil {
		if ctx.Err() == nil {
			r.markFailure(name, err)
		}
		return member
	}
	member.account = headers.Get("Chatgpt-Account-Id")
	return member
}

func (r *Router) pick(ctx context.Context, group string, g config.Group, path string, h http.Header, lookup func(string) (routeMember, bool)) (proxy.Source, affinity.Binding, int) {
	start := 0
	if path != "/v1/models" {
		start = r.next.Start(group, len(g.Subscriptions))
	}
	var quotaBlocked []string
	complete := true
	defer func() {
		if complete {
			for _, name := range quotaBlocked {
				r.rejectionCounts[rejectionKey{group, name, "policy"}]++
			}
		}
	}()
	for n := 0; n < len(g.Subscriptions); n++ {
		if ctx.Err() != nil {
			return nil, affinity.Binding{}, http.StatusServiceUnavailable
		}
		index := (start + n) % len(g.Subscriptions)
		name := g.Subscriptions[index]
		member, found := lookup(name)
		if !found {
			complete = false
			return nil, affinity.Binding{}, http.StatusServiceUnavailable
		}
		if member.quota >= 1 {
			quotaBlocked = append(quotaBlocked, name)
			continue
		}
		account := member.account
		if account == "" {
			continue
		}

		if values := h.Values("Chatgpt-Account-Id"); len(values) > 0 && (len(values) != 1 || values[0] != account) {
			return nil, affinity.Binding{}, http.StatusBadRequest
		}
		if path != "/v1/models" {
			r.next.Selected(group, index, len(g.Subscriptions))
		}
		return &source{Client: r.reg.Subscriptions[name].Client, router: r, name: name, group: g, groupName: group, account: account}, affinity.Binding{Subscription: name, Account: account}, 0
	}
	if len(quotaBlocked) > 0 {
		return nil, affinity.Binding{}, http.StatusTooManyRequests
	}
	return nil, affinity.Binding{}, http.StatusServiceUnavailable
}

func (r *Router) bound(group string, g config.Group, b affinity.Binding, lookup func(string) (routeMember, bool)) (proxy.Source, int) {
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
	member, found := lookup(b.Subscription)
	if !found {
		return nil, http.StatusServiceUnavailable
	}
	if member.quota >= 2 {
		return nil, http.StatusTooManyRequests
	}
	if member.account == "" {
		return nil, http.StatusServiceUnavailable
	}
	if member.account != b.Account {
		return nil, http.StatusConflict
	}
	return &source{Client: s.Client, router: r, name: b.Subscription, group: g, groupName: group, account: b.Account}, 0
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
	if r.reg.Store == nil && errors.Is(err, provider.ErrReauthenticate) {
		r.health[name] = permanentlyUnavailable
		return
	}
	if r.health[name].Equal(permanentlyUnavailable) {
		return
	}
	r.health[name] = time.Now().Add(5 * time.Second)
}

func (s *source) SubscriptionName() string { return s.name }
func (s *source) GroupName() string        { return s.groupName }

type source struct {
	provider.Client
	router           *Router
	name             string
	account          string
	key              string
	keyGroup         string
	binding          affinity.Binding
	generation       uint64
	group            config.Group
	groupName        string
	providerReported bool
}

func (s *source) Authorization(ctx context.Context) (http.Header, uint64, error) {
	h, g, err := s.router.authorize(ctx, s.Client)
	if err == nil && h.Get("Chatgpt-Account-Id") != s.account {
		return nil, 0, errors.New("ChatGPT account changed after affinity selection")
	}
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

type quotaObservation struct {
	windows               []provider.Window
	exhaustedUntil        time.Time
	exhaustedUnknown      bool
	exhaustionUnpublished bool
	checkedAt             time.Time
}

// quotaLevel returns 0 for eligible, 1 for existing bindings only, and 2 for rejection.
func (r *Router) quotaLevel(ctx context.Context, name string, client provider.Client, group config.Group) int {
	now := time.Now()
	observation := r.quota[name]
	storageCtx, storageCancel := context.WithTimeout(ctx, time.Second)
	defer storageCancel()
	persisted, persistErr := r.bindings.ReadQuota(storageCtx, name)
	if persistErr != nil {
		return 2
	}
	if persisted != nil && (!observation.exhaustionUnpublished || !persisted.Observed.Before(observation.checkedAt)) {
		observation.exhaustionUnpublished = false
		observation.exhaustedUntil = persisted.Until
		observation.exhaustedUnknown = persisted.Unknown
		if observation.checkedAt.Before(persisted.Observed) {
			observation.checkedAt = persisted.Observed
		}
	}
	if persisted == nil && !observation.exhaustionUnpublished {
		observation.exhaustedUntil = time.Time{}
		observation.exhaustedUnknown = false
	}
	refresh := observation.checkedAt.IsZero() || now.Sub(observation.checkedAt) >= 15*time.Second
	for _, w := range observation.windows {
		if !w.ResetsAt.IsZero() && w.ResetsAt.After(observation.checkedAt) && !now.Before(w.ResetsAt) {
			refresh = true
		}
	}
	if refresh {
		queryCtx, cancel := context.WithTimeout(ctx, time.Second)
		status, err := r.status(queryCtx, client)
		cancel()
		observation.checkedAt = now
		if err == nil && len(status.Windows) > 0 {
			valid := make([]provider.Window, 0, len(status.Windows))
			for _, w := range status.Windows {
				if w.DurationSeconds > 0 && w.UsedPercent >= 0 && w.UsedPercent <= 100 {
					valid = append(valid, w)
				}
			}
			if len(valid) > 0 {
				observation.windows = valid
				if observation.exhaustedUnknown {
					healthy := true
					for _, w := range valid {
						if 100-w.UsedPercent <= group.Quota.ForWindow(w.DurationSeconds).Reject {
							healthy = false
						}
					}
					if healthy && persisted == nil {
						observation.exhaustedUntil = time.Time{}
						observation.exhaustedUnknown = false
						observation.exhaustionUnpublished = false
					}
					if healthy && persisted != nil {
						current, err := r.bindings.Quota(storageCtx, name, func(current *affinity.QuotaRejection) (*affinity.QuotaRejection, error) {
							if current != nil && *current == *persisted {
								return nil, nil
							}
							return current, nil
						})
						if err == nil && current == nil {
							observation.exhaustedUntil = time.Time{}
							observation.exhaustedUnknown = false
						} else if err == nil {
							observation.exhaustedUntil = current.Until
							observation.exhaustedUnknown = current.Unknown
						}
					}
				}
			}
		}
	}
	level := 0
	if now.Before(observation.exhaustedUntil) {
		level = 2
	}
	for _, w := range observation.windows {
		if !w.ResetsAt.IsZero() && !now.Before(w.ResetsAt) {
			continue
		}
		limits := group.Quota.ForWindow(w.DurationSeconds)
		remaining := 100 - w.UsedPercent
		if remaining <= limits.Reject {
			level = 2
		} else if remaining <= limits.StopNew && level < 1 {
			level = 1
		}
	}
	r.quota[name] = observation
	return level
}

// QuotaRejected records an upstream exhaustion without replaying the request.
func (s *source) QuotaRejected(reset time.Time) {
	s.router.mu.Lock()
	defer s.router.mu.Unlock()
	if !s.providerReported {
		s.router.rejectionCounts[rejectionKey{s.groupName, s.name, "provider"}]++
		s.providerReported = true
	}
	observation := s.router.quota[s.name]
	observation.exhaustedUnknown = !reset.After(time.Now())
	if observation.exhaustedUnknown {
		reset = permanentlyUnavailable
	}
	observation.checkedAt = time.Now()
	observation.exhaustedUntil = reset
	storageCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := s.router.bindings.Quota(storageCtx, s.name, func(old *affinity.QuotaRejection) (*affinity.QuotaRejection, error) {
		next := &affinity.QuotaRejection{Until: reset, Unknown: observation.exhaustedUnknown, Observed: observation.checkedAt}
		if old != nil && old.Until.After(next.Until) {
			next.Until = old.Until
			next.Unknown = old.Unknown
		}
		return next, nil
	})
	observation.exhaustionUnpublished = err != nil
	s.router.quota[s.name] = observation
	if s.key != "" {
		_ = s.router.bindings.RejectKey(storageCtx, s.keyGroup, s.key, s.binding, s.generation)
	}
}

// AllowTurn checks quota for each inference turn on an existing socket.
func (s *source) AllowTurn(ctx context.Context) bool {
	if !s.router.lockSelection(ctx) {
		return false
	}
	defer s.router.mu.Unlock()
	allowed := s.router.quotaLevel(ctx, s.name, s.Client, s.group) < 2
	if allowed {
		s.providerReported = false
	}
	if !allowed {
		s.router.rejectionCounts[rejectionKey{s.groupName, s.name, "policy"}]++
	}
	if !allowed && s.key != "" {
		_ = s.router.bindings.RejectKey(ctx, s.keyGroup, s.key, s.binding, s.generation)
	}
	return allowed
}
