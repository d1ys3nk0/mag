// Package subscription manages configured credential stores and process locks.
package subscription

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"syscall"

	"github.com/d1ys3nk0/stp/internal/credential"
)

var ErrBusy = errors.New("subscription is in use")
var validName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

type Manager struct {
	root      string
	providers map[string]string
}
type Subscription struct {
	Provider string
	store    *credential.Store
	lock     *os.File
}

// Open uses only the supplied configuration. Legacy profile metadata is ignored.
func Open(providers map[string]string) (*Manager, error) {
	root := os.Getenv("STP_HOME")
	if root == "" {
		dir, err := os.UserConfigDir()
		if err != nil {
			return nil, err
		}
		root = filepath.Join(dir, "stp")
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	for _, dir := range []string{root, filepath.Join(root, "locks"), filepath.Join(root, "credentials")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
	}
	copyProviders := make(map[string]string, len(providers))
	for name, kind := range providers {
		if !validName.MatchString(name) || kind == "" {
			return nil, fmt.Errorf("invalid subscription %q", name)
		}
		copyProviders[name] = kind
	}
	return &Manager{root: root, providers: copyProviders}, nil
}

func (m *Manager) Root() string { return m.root }
func (m *Manager) Read(name string) (*Subscription, error) {
	kind, ok := m.providers[name]
	if !ok {
		return nil, os.ErrNotExist
	}
	return &Subscription{Provider: kind, store: credential.New(m.root, name)}, nil
}
func (m *Manager) Acquire(name string) (*Subscription, error) {
	s, err := m.Read(name)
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

// AcquireAll locks all configured names in lexical order and releases on failure.
func (m *Manager) AcquireAll() (map[string]*Subscription, error) {
	names := make([]string, 0, len(m.providers))
	for name := range m.providers {
		names = append(names, name)
	}
	sort.Strings(names)
	result := make(map[string]*Subscription, len(names))
	for _, name := range names {
		s, err := m.Acquire(name)
		if err != nil {
			for _, held := range result {
				_ = held.Close()
			}
			return nil, fmt.Errorf("acquire %q: %w", name, err)
		}
		result[name] = s
	}
	return result, nil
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
