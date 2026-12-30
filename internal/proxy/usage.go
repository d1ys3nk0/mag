package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/d1ys3nk0/mag/internal/usage"
)

type usageSubjectKey struct{}
type usageRequestIDKey struct{}

// UsageRequestID identifies repeated accounting updates for one HTTP request.
func UsageRequestID(ctx context.Context) string {
	id, _ := ctx.Value(usageRequestIDKey{}).(string)
	return id
}

func WithUsageSubject(ctx context.Context, subject usage.Subject) context.Context {
	return context.WithValue(ctx, usageSubjectKey{}, subject)
}

func usageSubject(ctx context.Context) usage.Subject {
	subject, _ := ctx.Value(usageSubjectKey{}).(usage.Subject)
	return subject
}

type UsageChecker interface {
	Check(context.Context, usage.Request) error
}

// NewUsageRouter checks budgets and records terminal stream usage before the response closes.
func NewUsageRouter(resolve Resolve, record, accounting Recorder, monitor bool, budgets UsageChecker) http.Handler {
	h := newRouter(resolve, "", record, monitor)
	h.budgets, h.accounting = budgets, accounting
	return h
}

func (h *handler) checkUsage(ctx context.Context, model, operation string, started time.Time) error {
	subject := usageSubject(ctx)
	if h.budgets == nil || subject.UserID == "" {
		return nil
	}
	var units []string
	switch operation {
	case "responses", "response.create", "compact", "chat_completions":
		units = []string{"input", "input_uncached", "output", "total", "total_uncached"}
	case "embeddings":
		units = []string{"input", "input_uncached", "total", "total_uncached", "texts"}
	case "transcriptions":
		units = []string{"audio_seconds"}
	default:
		return nil
	}
	return h.budgets.Check(ctx, usage.Request{Subject: subject, Model: model, Started: started, Units: units})
}

type usageError struct {
	Type       string          `json:"type"`
	Status     int             `json:"status"`
	Code       string          `json:"code"`
	Message    string          `json:"message"`
	Limit      *usage.Exceeded `json:"limit,omitempty"`
	RetryAfter int64           `json:"retry_after,omitempty"`
}

func formatUsageError(err error) usageError {
	if limit, ok := errors.AsType[*usage.Exceeded](err); ok {
		retry := int64(math.Ceil(limit.RetryAfter(time.Now()).Seconds()))
		return usageError{Type: "error", Status: http.StatusTooManyRequests, Code: "usage_limit_exceeded",
			Message: "usage limit exceeded", Limit: limit, RetryAfter: max(0, retry)}
	}
	return usageError{Type: "error", Status: http.StatusServiceUnavailable, Code: "usage_unavailable", Message: "usage enforcement unavailable"}
}

func WriteUsageError(w http.ResponseWriter, err error) int {
	failure := formatUsageError(err)
	w.Header().Set("Content-Type", "application/json")
	if failure.RetryAfter > 0 {
		w.Header().Set("Retry-After", strconv.FormatInt(failure.RetryAfter, 10))
	}
	w.WriteHeader(failure.Status)
	_ = json.NewEncoder(w).Encode(failure)
	return failure.Status
}

// UsageMeasurement maps observed upstream token fields to budget units.
func UsageMeasurement(event metrics.Event) usage.Measurement {
	units := make(map[string]float64, len(event.Consumption)+7)
	for name, value := range event.Consumption {
		units[name] = value
	}
	input, inputKnown := event.Usage["input"]
	output, outputKnown := event.Usage["output"]
	total, totalKnown := event.Usage["total"]
	if totalKnown && inputKnown && !outputKnown && total >= input && event.Operation != "embeddings" {
		output, outputKnown = total-input, true
	}
	if totalKnown && outputKnown && !inputKnown && total >= output {
		input, inputKnown = total-output, true
	}
	if totalKnown && event.Operation == "embeddings" && !inputKnown {
		input, inputKnown = total, true
	}
	cached := min(event.Usage["cached_input"], input)
	if inputKnown {
		units["input"] = float64(input)
		units["input_uncached"] = float64(input - cached)
	}
	if outputKnown {
		units["output"] = float64(output)
	}
	if totalKnown && !inputKnown && !outputKnown {
		units["total"] = float64(total)
		units["total_uncached"] = float64(total - min(total, event.Usage["cached_input"]))
	} else if inputKnown || outputKnown {
		units["total"] = float64(input) + float64(output)
		units["total_uncached"] = float64(input-cached) + float64(output)
	}
	for _, name := range []string{"cached_input", "reasoning"} {
		if value, ok := event.Usage[name]; ok {
			units[name] = float64(value)
		}
	}
	return usage.Measurement{Outcome: event.Outcome, Units: units, Gaps: event.Unknown}
}
