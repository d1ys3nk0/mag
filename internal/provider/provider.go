// Package provider defines the boundary between subscription sessions and transport.
package provider

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"
)

var ErrReauthenticate = errors.New("subscription credentials were rejected; reauthenticate with stp auth")

// Store holds a single profile's opaque credentials.
type Store interface {
	Load() ([]byte, error)
	Save([]byte) error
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
	Account string   `json:"account,omitempty"`
	Plan    string   `json:"plan,omitempty"`
	Windows []Window `json:"windows,omitempty"`
	Credits string   `json:"credits,omitempty"`
}

type Window struct {
	Name        string    `json:"name"`
	UsedPercent float64   `json:"used_percent"`
	ResetsAt    time.Time `json:"resets_at"`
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
