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
	if c.acceptShared(current, false) {
		// Another replica already replaced the credential targeted by this
		// process's maintenance timer or upstream rejection.
		proactive = false
	}
	if current.Revoked {
		return errReauthenticate
	}
	claims, err := readClaims(current.AccessToken)
	if err != nil {
		return err
	}
	if c.pending == nil && !proactive && !c.forceRefresh && time.Until(time.Unix(claims.Expires, 0)) > time.Minute {
		return nil
	}
	if time.Now().Before(c.retryAfter) {
		return c.retryError
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Keep the transaction alive long enough to persist a rotation even if
	// its caller disconnects during the OAuth exchange.
	refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	var next credentials
	var exchanged bool
	err = store.UpdateContext(refreshCtx, func(latest []byte) ([]byte, error) {
		if latest == nil {
			return nil, os.ErrNotExist
		}
		var err error
		next, err = decodeStored(latest)
		if err != nil {
			return nil, err
		}
		if next != current {
			return latest, nil
		}
		if c.pending != nil {
			next = *c.pending
			exchanged = true
			return json.Marshal(next)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		deadline, _ := refreshCtx.Deadline()
		if time.Until(deadline) < c.http.Timeout+5*time.Second {
			return nil, errors.New("insufficient transaction time to refresh ChatGPT credentials")
		}
		next, err = c.refresh(refreshCtx, current)
		if errors.Is(err, errReauthenticate) {
			next = credentials{Revoked: true}
		} else if err != nil {
			return nil, err
		}
		exchanged = true
		next.Revision = rand.Text()
		c.pending = &next
		return json.Marshal(next)
	})
	if err != nil {
		var rate *retryableError
		var delay time.Duration
		if errors.As(err, &rate) {
			delay = rate.delay
		}
		c.deferRetry(err, delay)
		return err
	}
	c.pending = nil
	c.acceptShared(next, exchanged)
	if next.Revoked {
		return errReauthenticate
	}
	// A replacement supplied by a concurrent login can itself be expiring.
	// Let the next request coordinate its refresh against the new record.
	claims, err = readClaims(next.AccessToken)
	if err != nil {
		return err
	}
	if time.Until(time.Unix(claims.Expires, 0)) <= time.Minute {
		return errors.New("ChatGPT credentials changed during refresh and expire soon")
	}
	return nil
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
