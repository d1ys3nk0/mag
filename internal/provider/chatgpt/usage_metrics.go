package chatgpt

import (
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"strconv"

	"github.com/d1ys3nk0/mag/internal/provider"
)

type usagePayload struct {
	AccountID  string     `json:"account_id"`
	Plan       string     `json:"plan_type"`
	RateLimit  rateLimits `json:"rate_limit"`
	Additional []struct {
		Name      string     `json:"limit_name"`
		Feature   string     `json:"metered_feature"`
		RateLimit rateLimits `json:"rate_limit"`
	} `json:"additional_rate_limits"`
	CodeReview   rateLimits                            `json:"code_review_rate_limit"`
	ReachedType  string                                `json:"rate_limit_reached_type"`
	Models       map[string]map[string]json.RawMessage `json:"model_usage"`
	Credits      map[string]json.RawMessage            `json:"credits"`
	Spend        map[string]json.RawMessage            `json:"spend_control"`
	ResetCredits map[string]json.RawMessage            `json:"rate_limit_reset_credits"`
}

var usageLabel = regexp.MustCompile(`^[a-zA-Z0-9._:-]{1,80}$`)
var limitUnsafe = regexp.MustCompile(`[^a-zA-Z0-9._:-]+`)

func (u usagePayload) metricSamples() ([]provider.UsageSample, error) {
	var out []provider.UsageSample
	seen := make(map[string]bool)
	invalid := false
	emit := func(name string, value float64, labels map[string]string) {
		for _, label := range labels {
			if !usageLabel.MatchString(label) {
				invalid = true
				return
			}
		}
		raw, _ := json.Marshal(labels)
		key := name + string(raw)
		if math.IsNaN(value) || math.IsInf(value, 0) || seen[key] {
			invalid = true
			return
		}
		seen[key] = true
		out = append(out, provider.UsageSample{Name: name, Value: value, Labels: labels})
	}
	optional := func(name string, raw json.RawMessage, labels map[string]string) {
		if len(raw) == 0 || string(raw) == "null" {
			return
		}
		n, ok := numeric(raw)
		if !ok {
			invalid = true
			return
		}
		emit(name, n, labels)
	}
	limit := func(name string, r rateLimits) {
		labels := map[string]string{"limit": name}
		optional("requests_allowed", r.Allowed, labels)
		optional("limit_reached", r.Reached, labels)
		for label, w := range map[string]*usageWindow{"primary": r.Primary, "secondary": r.Secondary} {
			if w == nil {
				continue
			}
			labels := map[string]string{"limit": name, "window": label}
			if w.Used != nil {
				emit("usage_ratio", *w.Used/100, labels)
			}
			if w.Seconds != nil {
				emit("limit_window_seconds", float64(*w.Seconds), labels)
			}
			if w.ResetAt != nil {
				emit("limit_reset_timestamp_seconds", float64(*w.ResetAt), labels)
			}
			if w.ResetAfter != nil {
				emit("limit_reset_after_seconds", float64(*w.ResetAfter), labels)
			}
		}
	}
	if u.Plan != "" {
		emit("subscription_info", 1, map[string]string{"plan": u.Plan})
	}
	limit("main", u.RateLimit)
	limit("code_review", u.CodeReview)
	for _, entry := range u.Additional {
		name := entry.Feature
		if name == "" {
			name = entry.Name
		}
		limit(limitUnsafe.ReplaceAllString(name, "_"), entry.RateLimit)
	}
	if u.ReachedType != "" {
		emit("limit_reached_info", 1, map[string]string{"reason": u.ReachedType})
	}
	for model, details := range u.Models {
		labels := map[string]string{"model": model}
		optional("model_available", details["available"], labels)
		optional("model_available_at_timestamp_seconds", details["available_at"], labels)
		optional("model_credits_would_enable", details["credits_would_enable"], labels)
	}
	optional("credits_available", u.Credits["has_credits"], nil)
	for _, key := range []string{"unlimited", "overage_limit_reached", "balance"} {
		optional("credits_"+key, u.Credits[key], nil)
	}
	for _, kind := range []string{"local", "cloud"} {
		raw := u.Credits["approx_"+kind+"_messages"]
		if len(raw) == 0 || string(raw) == "null" {
			continue
		}
		var bounds []json.RawMessage
		if json.Unmarshal(raw, &bounds) != nil || (len(bounds) != 0 && len(bounds) != 2) {
			invalid = true
			continue
		}
		if len(bounds) == 0 {
			continue
		}
		for i, name := range []string{"min", "max"} {
			optional("credits_approx_messages", bounds[i], map[string]string{"kind": kind, "bound": name})
		}
	}
	for _, key := range []string{"reached", "individual_limit"} {
		optional("spend_control_"+key, u.Spend[key], nil)
	}
	for _, key := range []string{"available_count", "applicable_available_count"} {
		optional("reset_credits_"+key, u.ResetCredits[key], nil)
	}
	if invalid || u.Plan == "" || (u.RateLimit.Primary == nil && u.RateLimit.Secondary == nil && len(u.RateLimit.Allowed) == 0 && len(u.RateLimit.Reached) == 0) {
		return nil, provider.UsageError{Reason: "invalid", Err: errors.New("invalid ChatGPT usage metrics")}
	}
	return out, nil
}

func numeric(raw json.RawMessage) (float64, bool) {
	switch string(raw) {
	case "true":
		return 1, true
	case "false":
		return 0, true
	}
	var str string
	if json.Unmarshal(raw, &str) == nil {
		raw = []byte(str)
	}
	value, err := strconv.ParseFloat(string(raw), 64)
	return value, err == nil
}
