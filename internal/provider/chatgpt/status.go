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

	"github.com/d1ys3nk0/stp/internal/provider"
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

// ReadStatus reads persisted authorization without updating it. Use this
// while another process owns the right to refresh the profile.
func (c *Client) ReadStatus(ctx context.Context) (provider.Status, error) {
	raw, err := c.store.Load()
	if errors.Is(err, os.ErrNotExist) {
		return provider.Status{}, errors.New("profile has no ChatGPT credentials; use stp auth")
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
	Used    *float64 `json:"used_percent"`
	Seconds int64    `json:"limit_window_seconds"`
	ResetAt int64    `json:"reset_at"`
}

type rateLimits struct {
	Primary   *usageWindow `json:"primary_window"`
	Secondary *usageWindow `json:"secondary_window"`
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
		switch {
		case window.Seconds > 0 && window.Seconds%86400 == 0:
			label = fmt.Sprintf("%d-day", window.Seconds/86400)
		case window.Seconds > 0 && window.Seconds%3600 == 0:
			label = fmt.Sprintf("%d-hour", window.Seconds/3600)
		case window.Seconds > 0 && window.Seconds%60 == 0:
			label = fmt.Sprintf("%d-minute", window.Seconds/60)
		}
		var reset time.Time
		if window.ResetAt > 0 {
			reset = time.Unix(window.ResetAt, 0).UTC()
		}
		out = append(out, provider.Window{Name: name + " " + label, UsedPercent: *window.Used, ResetsAt: reset})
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
		return provider.Status{}, errors.New("ChatGPT usage endpoint is unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden {
		return provider.Status{}, errReauthenticate
	}
	if response.StatusCode != http.StatusOK {
		return provider.Status{}, fmt.Errorf("ChatGPT usage lookup failed (HTTP %d)", response.StatusCode)
	}
	var usage struct {
		AccountID  string     `json:"account_id"`
		Plan       string     `json:"plan_type"`
		RateLimit  rateLimits `json:"rate_limit"`
		Additional []struct {
			Name      string     `json:"limit_name"`
			RateLimit rateLimits `json:"rate_limit"`
		} `json:"additional_rate_limits"`
		Credits struct {
			Unlimited bool   `json:"unlimited"`
			Balance   string `json:"balance"`
		} `json:"credits"`
	}
	if err := decodeResponse(response.Body, &usage); err != nil {
		return provider.Status{}, errors.New("invalid ChatGPT usage response")
	}
	if usage.AccountID != "" && usage.AccountID != state.AccountID {
		return provider.Status{}, errors.New("ChatGPT usage response does not match the profile account")
	}
	credits := displayText(usage.Credits.Balance)
	if usage.Credits.Unlimited {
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
