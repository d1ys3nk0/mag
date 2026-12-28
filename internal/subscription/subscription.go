// Package subscription manages configured credential stores and process locks.
package subscription

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/credential"
	"github.com/d1ys3nk0/mag/internal/provider"
	"github.com/d1ys3nk0/mag/internal/provider/chatgpt"
	"github.com/d1ys3nk0/mag/internal/secret"
)

var ErrBusy = errors.New("subscription is in use")
var validName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

type Manager struct {
	root string
}
type Subscription struct {
	Provider string
	Client   provider.Client
	store    *credential.Store
	lock     *os.File
}

// StateRoot resolves the MAG state directory without opening any stores.
func StateRoot() (string, error) {
	root := os.Getenv("MAG_HOME")
	if root == "" {
		dir, err := os.UserConfigDir()
		if err != nil {
			return "", err
		}
		root = filepath.Join(dir, "mag")
	}
	return filepath.Abs(root)
}

// Open uses only the supplied configuration. Legacy profile metadata is ignored.
func Open() (*Manager, error) {
	root, err := StateRoot()
	if err != nil {
		return nil, err
	}
	for _, dir := range []string{root, filepath.Join(root, "locks"), filepath.Join(root, "credentials")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
	}
	return &Manager{root: root}, nil
}

func (m *Manager) Root() string { return m.root }
func (m *Manager) Read(name, kind string) (*Subscription, error) {
	if !validName.MatchString(name) {
		return nil, fmt.Errorf("invalid subscription %q", name)
	}
	if kind != "chatgpt" {
		return nil, fmt.Errorf("unsupported provider %q", kind)
	}
	s := &Subscription{Provider: kind, store: credential.New(m.root, name)}
	s.Client = chatgpt.New(s)
	return s, nil
}
func (m *Manager) Acquire(name, kind string) (*Subscription, error) {
	s, err := m.Read(name, kind)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(m.root, "locks", name+".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, ErrBusy
		}
		return nil, err
	}
	s.lock = f
	return s, nil
}

// Registry holds one locked client for each configured subscription.
type Registry struct {
	InitialUsage   map[string]provider.UsageReading
	Subscriptions  map[string]*Subscription
	UpstreamTokens map[string]string
	Root           string
	cancel         context.CancelFunc
	maintenance    sync.WaitGroup
}

// StartMaintenance starts one worker for each named subscription that supports it.
func (r *Registry) StartMaintenance(ctx context.Context, report func(string, provider.CredentialEvent)) {
	ctx, r.cancel = context.WithCancel(ctx)
	for name, s := range r.Subscriptions {
		if m, ok := s.Client.(provider.CredentialMaintainer); ok {
			r.maintenance.Add(1)
			go func() {
				defer r.maintenance.Done()
				m.MaintainCredentials(ctx, func(event provider.CredentialEvent) { report(name, event) })
			}()
		}
	}
}

// StopMaintenance requests cancellation without waiting for active workers.
func (r *Registry) StopMaintenance() {
	if r.cancel != nil {
		r.cancel()
	}
}

func (r *Registry) Close() error {
	r.StopMaintenance()
	r.maintenance.Wait()
	var result error
	for _, s := range r.Subscriptions {
		result = errors.Join(result, s.Close())
	}
	return result
}
func (m *Manager) Delete(name string) error {
	s, err := m.Acquire(name, "chatgpt")
	if err != nil {
		return err
	}
	defer s.Close()
	return s.Delete()
}

// Start acquires every lock before validating credentials with bounded concurrency.
func (m *Manager) Start(ctx context.Context, cfg *config.Config) (*Registry, error) {
	names := make([]string, 0, len(cfg.Subscriptions))
	for name := range cfg.Subscriptions {
		names = append(names, name)
	}
	sort.Strings(names)
	r := &Registry{
		Subscriptions:  make(map[string]*Subscription, len(names)),
		UpstreamTokens: make(map[string]string, len(cfg.Upstreams)),
		Root:           m.root,
	}
	for name, upstream := range cfg.Upstreams {
		if upstream.Unauthenticated {
			r.UpstreamTokens[name] = ""
			continue
		}
		token, err := secret.Token(upstream.APIKeyEnv, upstream.APIKeyFile)
		if err != nil {
			return nil, fmt.Errorf("upstream %q: %w", name, err)
		}
		r.UpstreamTokens[name] = token
	}

	// A mixed group can still serve local models when its ChatGPT session is
	// unavailable. A failed lock acquisition remains fatal for every subscription.
	mixed := make(map[string]bool)
	for _, group := range cfg.Groups {
		if len(group.Upstreams) != 0 {
			for _, name := range group.Subscriptions {
				mixed[name] = true
			}
		}
	}
	for _, name := range names {
		s, err := m.Acquire(name, cfg.Subscriptions[name].Provider)
		if err != nil {
			_ = r.Close()
			return nil, fmt.Errorf("acquire %q: %w", name, err)
		}
		r.Subscriptions[name] = s
	}
	var wg sync.WaitGroup
	sem := make(chan struct{}, 4)
	errs := make([]error, len(names))
	initial := make([]provider.UsageReading, len(names))
	for i, name := range names {
		wg.Add(1)
		go func(i int, name string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				errs[i] = ctx.Err()
				return
			}
			start := time.Now()
			status, err := r.Subscriptions[name].Client.Status(ctx)
			if err != nil && !mixed[name] {
				errs[i] = fmt.Errorf("validate %q: %w", name, err)
				return
			}
			initial[i] = provider.UsageReading{Samples: status.Usage, Error: errors.Join(err, status.UsageErr), Finished: time.Now(), Duration: time.Since(start)}
		}(i, name)
	}
	wg.Wait()
	if err := errors.Join(append(errs, ctx.Err())...); err != nil {
		_ = r.Close()
		return nil, err
	}
	r.InitialUsage = make(map[string]provider.UsageReading, len(names))
	for i, name := range names {
		r.InitialUsage[name] = initial[i]
	}
	return r, nil
}
func (s *Subscription) Load() ([]byte, error) { return s.store.Load() }
func (s *Subscription) Save(data []byte) error {
	if s.lock == nil {
		return errors.New("subscription is read-only or closed")
	}
	return s.store.Save(data)
}
func (s *Subscription) Delete() error {
	if s.lock == nil {
		return errors.New("subscription is read-only or closed")
	}
	return s.store.Delete()
}
func (s *Subscription) Close() error {
	if s.lock == nil {
		return nil
	}
	err := syscall.Flock(int(s.lock.Fd()), syscall.LOCK_UN)
	closeErr := s.lock.Close()
	s.lock = nil
	if err != nil {
		return err
	}
	return closeErr
}
