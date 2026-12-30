package chatgpt

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/d1ys3nk0/mag/internal/provider"
)

func (c *Client) ensureShared(ctx context.Context, store provider.SharedStore, proactive bool) error {
	for {
		raw, err := store.LoadContext(ctx)
		if errors.Is(err, os.ErrNotExist) {
			c.current = nil
			c.pending = nil
			c.retryAfter = time.Time{}
			c.forceRefresh = false
			c.nextRefresh = time.Time{}
			return errors.New("profile has no ChatGPT credentials; use mag auth")
		}
		if err != nil {
			return fmt.Errorf("load ChatGPT credentials: %w", err)
		}
		current, err := decodeStored(raw)
		if err != nil {
			return err
		}
		if current.Revoked {
			return errReauthenticate
		}
		if current.RefreshUntil != 0 {
			if time.Now().UnixMilli() >= current.RefreshUntil {
				return fmt.Errorf("ChatGPT refresh outcome is unknown: %w", errReauthenticate)
			}
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
				continue
			}
		}
		if c.acceptShared(current, false) {
			proactive = false
		}
		claims, err := readClaims(current.AccessToken)
		if err != nil {
			return err
		}

		if retryAt := time.UnixMilli(current.RetryAt); time.Now().Before(retryAt) {
			err := errors.New("ChatGPT refresh is rate limited")
			c.retryAfter, c.retryError = retryAt, err
			return err
		}
		if !proactive && !c.forceRefresh && time.Until(time.Unix(claims.Expires, 0)) > time.Minute {
			return nil
		}
		if time.Now().Before(c.retryAfter) {
			return c.retryError
		}

		// Commit a unique fence before dispatching the exchange. A crash or
		// ambiguous issuer response leaves the old grant permanently fenced.
		attempt := current
		attempt.Revision = rand.Text()
		attempt.RefreshUntil = time.Now().Add(c.http.Timeout + 10*time.Second).UnixMilli()
		claimed, err := replaceShared(ctx, store, current, attempt)
		if err != nil {
			c.deferRetry(err, 0)
			return err
		}
		if !claimed {
			continue
		}

		exchangeCtx, cancel := context.WithDeadline(ctx, time.UnixMilli(attempt.RefreshUntil).Add(-5*time.Second))
		next, exchangeErr := c.refresh(exchangeCtx, current)
		cancel()
		switch {
		case errors.Is(exchangeErr, errReauthenticate):
			next = credentials{Revoked: true}
		case exchangeErr != nil:
			var rate *retryableError
			if !errors.As(exchangeErr, &rate) || !rate.safeRetry {
				return fmt.Errorf("ChatGPT refresh outcome is unknown: %w", exchangeErr)
			}
			next = current
			next.RetryAt = time.Now().Add(max(rate.delay, 5*time.Second)).UnixMilli()
		default:
			next.RetryAt = 0
		}
		next.Revision = rand.Text()

		// A canceled caller must not discard a known rotation. A concurrent
		// login or logout supersedes this attempt; never overwrite it.
		publishCtx, stopPublish := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		published, err := replaceShared(publishCtx, store, attempt, next)
		stopPublish()
		if err != nil {
			return fmt.Errorf("save ChatGPT refresh outcome: %w", err)
		}
		if !published {
			continue
		}
		if exchangeErr != nil {
			return exchangeErr
		}
		c.acceptShared(next, true)
		return nil
	}
}

func replaceShared(ctx context.Context, store provider.SharedStore, expected, next credentials) (bool, error) {
	replaced := false
	err := store.UpdateContext(ctx, func(latest []byte) ([]byte, error) {
		if latest == nil {
			return nil, os.ErrNotExist
		}
		stored, err := decodeStored(latest)
		if err != nil {
			return nil, err
		}
		if stored != expected {
			return latest, nil
		}
		replaced = true
		return json.Marshal(next)
	})
	return replaced, err
}

func (c *Client) acceptShared(next credentials, issued bool) bool {
	if c.current != nil && *c.current == next {
		if issued {
			c.forceRefresh = false
			c.schedule(true)
		}
		return false
	}
	c.current = &next
	c.pending = nil
	c.generation++
	c.forceRefresh = false
	c.retryAfter = time.Time{}
	c.retryError = nil
	c.retryCount = 0
	c.schedule(issued)
	return true
}
