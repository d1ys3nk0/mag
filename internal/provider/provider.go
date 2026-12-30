// Package provider defines the boundary between subscription sessions and transport.
package provider

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"
)

var ErrReauthenticate = errors.New("subscription credentials were rejected; reauthenticate with mag auth")

// Store holds a single profile's opaque credentials.
type Store interface {
	Load() ([]byte, error)
	Save([]byte) error
}

// SharedStore serializes credential changes across service replicas. A nil
// record indicates missing credentials, and returning nil deletes the record.
type SharedStore interface {
	Store
	LoadContext(context.Context) ([]byte, error)
	UpdateContext(context.Context, func([]byte) ([]byte, error)) error
}

// Client supplies routing and identity without access to inference payloads.
type Client interface {
	Login(ctx context.Context, method, file string) error
	Status(context.Context) (Status, error)
	// ReadStatus never rotates credentials while a different process owns the session.
	ReadStatus(context.Context) (Status, error)
	Target(method, path string) (*url.URL, int)
	Authorization(context.Context) (http.Header, uint64, error)
	Invalidate(uint64)
}

type Status struct {
	Account  string        `json:"account,omitempty"`
	Plan     string        `json:"plan,omitempty"`
	Windows  []Window      `json:"windows,omitempty"`
	Credits  string        `json:"credits,omitempty"`
	Usage    []UsageSample `json:"-"`
	UsageErr error         `json:"-"`
}

type Window struct {
	DurationSeconds int64     `json:"duration_seconds,omitempty"`
	Name            string    `json:"name"`
	UsedPercent     float64   `json:"used_percent"`
	ResetsAt        time.Time `json:"resets_at"`
}

// CredentialMaintainer keeps a locked subscription's credentials current until cancellation.
type CredentialMaintainer interface {
	MaintainCredentials(context.Context, func(CredentialEvent))
}

const (
	CredentialScheduled = "scheduled"
	CredentialRefreshed = "refreshed"
	CredentialRetry     = "retry"
	CredentialRecovered = "recovered"
	CredentialRevoked   = "revoked"
)

// CredentialEvent carries only the event kind and a scheduling delay.
type CredentialEvent struct {
	Kind  string
	Delay time.Duration
}

type UsageSample struct {
	Name   string
	Value  float64
	Labels map[string]string
}

type UsageError struct {
	Reason string
	Err    error
}

func (e UsageError) Error() string { return e.Err.Error() }
func (e UsageError) Unwrap() error { return e.Err }

func UsageErrorReason(err error) string {
	var lookup UsageError
	switch {
	case errors.As(err, &lookup):
		return lookup.Reason
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, ErrReauthenticate):
		return "auth"
	case err == nil:
		return "invalid"
	default:
		return "file"
	}
}

type UsageReading struct {
	Samples  []UsageSample
	Error    error
	Finished time.Time
	Duration time.Duration
}
