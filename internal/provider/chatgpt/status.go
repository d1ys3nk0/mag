package chatgpt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
	"unicode"

	"github.com/d1ys3nk0/mag/internal/provider"
)

func (c *Client) Status(ctx context.Context) (provider.Status, error) {
	state, generation, err := c.authorize(ctx)
	if err != nil {
		return provider.Status{}, err
	}
	status, err := c.usage(ctx, state)
	if !errors.Is(err, errReauthenticate) {
		return status, err
	}

	// The usage lookup is read-only and can be repeated after a refresh.
	c.Invalidate(generation)
	state, generation, err = c.authorize(ctx)
	if err != nil {
		return provider.Status{}, err
	}
	status, err = c.usage(ctx, state)
	if errors.Is(err, errReauthenticate) {
		c.Invalidate(generation)
	}
	return status, err
}

// ReadStatus reads persisted authorization without updating it.
func (c *Client) ReadStatus(ctx context.Context) (provider.Status, error) {
	var raw []byte
	var err error
	if store, ok := c.store.(provider.SharedStore); ok {
		raw, err = store.LoadContext(ctx)
	} else {
		raw, err = c.store.Load()
	}
	if errors.Is(err, os.ErrNotExist) {
		return provider.Status{}, errors.New("profile has no ChatGPT credentials; use mag auth")
	}
	if err != nil {
		return provider.Status{}, fmt.Errorf("load ChatGPT credentials: %w", err)
	}
	state, err := decodeStored(raw)
	if err != nil {
		return provider.Status{}, err
	}
	if state.Revoked {
		return provider.Status{}, errReauthenticate
	}
	return c.usage(ctx, state)
}

type usageWindow struct {
	Used       *float64 `json:"used_percent"`
	Seconds    *int64   `json:"limit_window_seconds"`
	ResetAt    *int64   `json:"reset_at"`
	ResetAfter *int64   `json:"reset_after_seconds"`
}

type rateLimits struct {
	Allowed   json.RawMessage `json:"allowed"`
	Reached   json.RawMessage `json:"limit_reached"`
	Primary   *usageWindow    `json:"primary_window"`
	Secondary *usageWindow    `json:"secondary_window"`
}

func (limits rateLimits) appendWindows(out []provider.Window, name string) []provider.Window {
	for _, item := range []struct {
		label  string
		window *usageWindow
	}{{"primary", limits.Primary}, {"secondary", limits.Secondary}} {
		window := item.window
		if window == nil || window.Used == nil {
			continue
		}
		label := item.label
		var seconds int64
		if window.Seconds != nil {
			seconds = *window.Seconds
		}
		switch {
		case seconds > 0 && seconds%86400 == 0:
			label = fmt.Sprintf("%d-day", seconds/86400)
		case seconds > 0 && seconds%3600 == 0:
			label = fmt.Sprintf("%d-hour", seconds/3600)
		case seconds > 0 && seconds%60 == 0:
			label = fmt.Sprintf("%d-minute", seconds/60)
		}
		var reset time.Time
		if window.ResetAt != nil && *window.ResetAt > 0 {
			reset = time.Unix(*window.ResetAt, 0).UTC()
		} else if window.ResetAfter != nil && *window.ResetAfter > 0 {
			reset = time.Now().Add(time.Duration(*window.ResetAfter) * time.Second).UTC()
		}
		out = append(out, provider.Window{Name: name + " " + label, DurationSeconds: seconds, UsedPercent: *window.Used, ResetsAt: reset})
	}
	return out
}

func (c *Client) usage(ctx context.Context, state credentials) (provider.Status, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.usageURL, nil)
	if err != nil {
		return provider.Status{}, errors.New("create ChatGPT usage request")
	}
	request.Header = authHeaders(state)
	request.Header.Set("Accept", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return provider.Status{}, ctx.Err()
		}
		return provider.Status{}, provider.UsageError{Reason: "network", Err: errors.New("ChatGPT usage endpoint is unavailable")}
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden {
		return provider.Status{}, errReauthenticate
	}
	if response.StatusCode != http.StatusOK {
		reason := "upstream"
		if response.StatusCode == http.StatusTooManyRequests {
			reason = "throttled"
		}
		return provider.Status{}, provider.UsageError{Reason: reason, Err: fmt.Errorf("ChatGPT usage lookup failed (HTTP %d)", response.StatusCode)}
	}
	var usage usagePayload
	if err := decodeResponse(response.Body, &usage); err != nil {
		return provider.Status{}, provider.UsageError{Reason: "invalid", Err: errors.New("invalid ChatGPT usage response")}
	}
	if usage.AccountID != "" && usage.AccountID != state.AccountID {
		return provider.Status{}, provider.UsageError{Reason: "invalid", Err: errors.New("ChatGPT usage response does not match the profile account")}
	}
	var balance string
	_ = json.Unmarshal(usage.Credits["balance"], &balance)
	credits := displayText(balance)
	if string(usage.Credits["unlimited"]) == "true" {
		credits = "unlimited"
	}
	account := state.AccountID
	if email := displayText(state.AccountEmail); email != "" {
		account = email
	}
	status := provider.Status{Account: account, Plan: displayText(usage.Plan), Credits: credits}
	status.Windows = usage.RateLimit.appendWindows(status.Windows, "Codex")
	for _, limit := range usage.Additional {
		name := displayText(limit.Name)
		if name == "" {
			name = "Additional"
		}
		status.Windows = limit.RateLimit.appendWindows(status.Windows, name)
	}
	status.Usage, status.UsageErr = usage.metricSamples()
	return status, nil
}

func decodeResponse(body io.Reader, dst any) error {
	raw, err := io.ReadAll(io.LimitReader(body, maxRecordSize+1))
	if err != nil {
		return err
	}
	if len(raw) > maxRecordSize {
		return errors.New("ChatGPT response exceeds size limit")
	}
	return json.Unmarshal(raw, dst)
}

func displayText(value string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsPrint(r) {
			return r
		}
		return -1
	}, value)
}
