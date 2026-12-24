package chatgpt

import (
	"context"
	"errors"
	"time"

	"github.com/d1ys3nk0/mag/internal/provider"
)

var _ provider.CredentialMaintainer = (*Client)(nil)

// MaintainCredentials keeps an idle subscription usable until its context ends.
func (c *Client) MaintainCredentials(ctx context.Context, report func(provider.CredentialEvent)) {
	emit := func(kind string, delay time.Duration) {
		if report != nil {
			report(provider.CredentialEvent{Kind: kind, Delay: delay})
		}
	}
	defer func() { _ = c.acquire(context.Background()); c.release() }()
	failed := false
	for {
		if ctx.Err() != nil {
			return
		}
		if err := c.acquire(ctx); err != nil {
			return
		}
		if ctx.Err() != nil {
			c.release()
			return
		}
		now := time.Now()
		due := c.current == nil || c.forceRefresh || c.pending != nil || (!c.nextRefresh.IsZero() && !now.Before(c.nextRefresh))
		if now.Before(c.retryAfter) {
			due = false
		}
		var err error
		var changed bool
		if due {
			generation := c.generation
			hadCurrent := c.current != nil
			err = c.ensureCurrent(ctx, c.current != nil && c.pending == nil)
			changed = c.generation != generation && (hadCurrent || c.generation > generation+1)
		}
		revoked := c.current != nil && c.current.Revoked
		delay := time.Duration(0)
		if !c.retryAfter.IsZero() && time.Now().Before(c.retryAfter) {
			delay = time.Until(c.retryAfter)
		} else if !c.nextRefresh.IsZero() {
			delay = time.Until(c.nextRefresh)
			if delay < 0 {
				delay = 0
			}
		} else if err != nil {
			delay = 5 * time.Second
		}
		c.release()
		if ctx.Err() != nil {
			return
		}
		if revoked || errors.Is(err, errReauthenticate) {
			emit(provider.CredentialRevoked, 0)
			return
		}
		if err != nil {
			failed = true
			emit(provider.CredentialRetry, delay)
		} else if changed {
			if failed {
				emit(provider.CredentialRecovered, 0)
				failed = false
			} else {
				emit(provider.CredentialRefreshed, 0)
			}
		}
		emit(provider.CredentialScheduled, delay)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return
		case <-c.wake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		}
	}
}
