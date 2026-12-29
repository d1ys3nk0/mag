package router

import (
	"fmt"
	"io"
	"sort"
	"strconv"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
)

type rejectionKey struct{ group, subscription, reason string }
type reassignmentKey struct{ group, from, to string }

// WriteSubscriptionMetrics observes cached routing state without contacting a provider.
func (r *Router) WriteSubscriptionMetrics(w io.Writer) {
	counts, countsErr := r.bindings.ConversationCounts()
	r.mu.Lock()
	health := make(map[string]time.Time, len(r.health))
	for k, v := range r.health {
		health[k] = v
	}
	quotas := make(map[string]quotaObservation, len(r.quota))
	for k, v := range r.quota {
		quotas[k] = v
	}
	rejections := make(map[rejectionKey]uint64, len(r.rejectionCounts))
	for k, v := range r.rejectionCounts {
		rejections[k] = v
	}
	reassignments := make(map[reassignmentKey]uint64, len(r.reassignmentCounts))
	for k, v := range r.reassignmentCounts {
		reassignments[k] = v
	}
	r.mu.Unlock()
	fmt.Fprintln(w, "# HELP mag_subscription_bindings Current conversation assignments excluding session aliases and key pins.\n# TYPE mag_subscription_bindings gauge")
	if countsErr == nil {
		names := make([]string, 0, len(r.cfg.Subscriptions))
		for name := range r.cfg.Subscriptions {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			fmt.Fprintf(w, "mag_subscription_bindings{subscription=%s} %d\n", strconv.Quote(name), counts[name])
		}
	}
	fmt.Fprintln(w, "# HELP mag_subscription_quota_policy_percent Effective remaining quota thresholds.\n# TYPE mag_subscription_quota_policy_percent gauge")
	groups := make([]string, 0, len(r.cfg.Groups))
	for group := range r.cfg.Groups {
		groups = append(groups, group)
	}
	sort.Strings(groups)
	for _, group := range groups {
		g := r.cfg.Groups[group]
		base := g.Quota.ForWindow(0)
		policy := func(window string, limits config.EffectiveQuota) {
			for _, v := range []struct {
				name  string
				value float64
			}{{"stop_new", limits.StopNew}, {"reject", limits.Reject}} {
				fmt.Fprintf(w, "mag_subscription_quota_policy_percent{group=%s,window=%s,threshold=%s} %g\n", strconv.Quote(group), strconv.Quote(window), strconv.Quote(v.name), v.value)
			}
		}
		policy("default", base)
		windows := make([]string, 0, len(g.Quota.Windows))
		for window := range g.Quota.Windows {
			windows = append(windows, window)
		}
		sort.Strings(windows)
		for _, window := range windows {
			limits := base
			x := g.Quota.Windows[window]
			if x.StopNew != nil {
				limits.StopNew = *x.StopNew
			}
			if x.Reject != nil {
				limits.Reject = *x.Reject
			}
			policy(window, limits)
		}
	}
	fmt.Fprintln(w, "# HELP mag_subscription_eligible Cached router eligibility; 1 means eligible under current observations.\n# TYPE mag_subscription_eligible gauge")
	now := time.Now()
	for _, group := range groups {
		g := r.cfg.Groups[group]
		for _, name := range g.Subscriptions {
			s := r.reg.Subscriptions[name]
			_, unhealthy := health[name]
			available := s != nil && s.Client != nil && !unhealthy
			o := quotas[name]
			level := 0
			if now.Before(o.exhaustedUntil) {
				level = 2
			}
			for _, window := range o.windows {
				if !window.ResetsAt.IsZero() && !now.Before(window.ResetsAt) {
					continue
				}
				limits := g.Quota.ForWindow(window.DurationSeconds)
				remaining := 100 - window.UsedPercent
				if remaining <= limits.Reject {
					level = 2
				} else if remaining <= limits.StopNew && level < 1 {
					level = 1
				}
			}
			for _, scope := range []struct {
				name    string
				allowed bool
			}{{"new", available && level < 1}, {"existing", available && level < 2}} {
				value := "0"
				if available && len(o.windows) == 0 && !now.Before(o.exhaustedUntil) {
					value = "NaN"
				} else if scope.allowed {
					value = "1"
				}
				fmt.Fprintf(w, "mag_subscription_eligible{group=%s,subscription=%s,scope=%s} %s\n", strconv.Quote(group), strconv.Quote(name), strconv.Quote(scope.name), value)
			}
		}
	}
	fmt.Fprintln(w, "# HELP mag_subscription_quota_rejections_total Quota-blocked subscription selection attempts and provider rejections in this process.\n# TYPE mag_subscription_quota_rejections_total counter")
	for k, v := range rejections {
		fmt.Fprintf(w, "mag_subscription_quota_rejections_total{group=%s,subscription=%s,reason=%s} %d\n", strconv.Quote(k.group), strconv.Quote(k.subscription), strconv.Quote(k.reason), v)
	}
	fmt.Fprintln(w, "# HELP mag_subscription_reassignments_total Completed key pin switches in this process.\n# TYPE mag_subscription_reassignments_total counter")
	for k, v := range reassignments {
		fmt.Fprintf(w, "mag_subscription_reassignments_total{group=%s,from_subscription=%s,to_subscription=%s} %d\n", strconv.Quote(k.group), strconv.Quote(k.from), strconv.Quote(k.to), v)
	}
}
