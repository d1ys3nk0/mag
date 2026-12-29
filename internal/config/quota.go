package config

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

type QuotaThresholds struct {
	StopNew *float64 `yaml:"stop_new_sessions_percent" json:"stop_new_sessions_percent,omitempty"`
	Reject  *float64 `yaml:"reject_requests_percent" json:"reject_requests_percent,omitempty"`
}
type Quota struct {
	Defaults QuotaThresholds            `yaml:"defaults" json:"defaults,omitempty"`
	Windows  map[string]QuotaThresholds `yaml:"windows" json:"windows,omitempty"`
}
type EffectiveQuota struct{ StopNew, Reject float64 }

func (q Quota) ForWindow(seconds int64) EffectiveQuota {
	result := EffectiveQuota{StopNew: 10, Reject: 5}
	apply := func(t QuotaThresholds) {
		if t.StopNew != nil {
			result.StopNew = *t.StopNew
		}
		if t.Reject != nil {
			result.Reject = *t.Reject
		}
	}
	apply(q.Defaults)
	for key, threshold := range q.Windows {
		if d, err := quotaDuration(key); err == nil && d == time.Duration(seconds)*time.Second {
			apply(threshold)
			break
		}
	}
	return result
}
func quotaDuration(s string) (time.Duration, error) {
	if strings.HasSuffix(s, "d") {
		n, err := strconv.ParseInt(strings.TrimSuffix(s, "d"), 10, 64)
		if err != nil || n <= 0 || n > int64((1<<63-1)/int64(24*time.Hour)) {
			return 0, fmt.Errorf("invalid duration %q", s)
		}
		return time.Duration(n) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 || d%time.Second != 0 {
		return 0, fmt.Errorf("invalid duration %q", s)
	}
	return d, nil
}
func (q Quota) validate() error {
	valid := func(v EffectiveQuota) bool {
		return !math.IsNaN(v.StopNew) && !math.IsNaN(v.Reject) && v.StopNew >= 0 && v.StopNew <= 100 && v.Reject >= 0 && v.Reject <= v.StopNew
	}
	if !valid(q.ForWindow(0)) {
		return fmt.Errorf("invalid quota defaults")
	}
	seen := map[time.Duration]bool{}
	for key := range q.Windows {
		d, err := quotaDuration(key)
		if err != nil {
			return err
		}
		if seen[d] {
			return fmt.Errorf("duplicate quota duration %q", key)
		}
		seen[d] = true
		if !valid(q.ForWindow(int64(d / time.Second))) {
			return fmt.Errorf("invalid quota window %q", key)
		}
	}
	return nil
}
