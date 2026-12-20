// Package profile manages named provider profiles and their process locks.
package profile

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"syscall"

	"github.com/d1ys3nk0/stp/internal/credential"
)

var ErrBusy = errors.New("profile is in use")
var validName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

type Manager struct{ root string }
type Info struct {
	Name          string `json:"name"`
	Provider      string `json:"provider"`
	Authenticated bool   `json:"authenticated"`
}
type Profile struct {
	Provider string
	store    *credential.Store
	lock     *os.File
	readOnly bool
}

type metadata struct {
	Name     string `json:"name"`
	Provider string `json:"provider"`
}

func Open() (*Manager, error) {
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
	for _, dir := range []string{root, filepath.Join(root, "profiles"), filepath.Join(root, "locks"), filepath.Join(root, "credentials")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
	}
	return &Manager{root: root}, nil
}
func checkName(name string) error {
	if !validName.MatchString(name) {
		return errors.New("profile name must start with an alphanumeric character and contain only letters, digits, hyphens or underscores")
	}
	return nil
}
func (m *Manager) path(name string) string { return filepath.Join(m.root, "profiles", name+".json") }
func (m *Manager) Add(name, provider string) error {
	if err := checkName(name); err != nil {
		return err
	}
	if provider == "" {
		return errors.New("provider is required")
	}
	data, err := json.Marshal(metadata{Name: name, Provider: provider})
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Join(m.root, "profiles"), ".stp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	defer f.Close()
	if err = f.Chmod(0600); err != nil {
		return err
	}
	if _, err = f.Write(data); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Link(tmp, m.path(name))
}
func (m *Manager) Read(name string) (*Profile, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(m.path(name))
	if err != nil {
		return nil, err
	}
	var meta metadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, fmt.Errorf("invalid profile: %w", err)
	}
	if meta.Name != name {
		return nil, os.ErrNotExist
	}
	if meta.Provider == "" {
		return nil, errors.New("profile has no provider")
	}
	return &Profile{Provider: meta.Provider, store: credential.New(m.root, name), readOnly: true}, nil
}
func (m *Manager) Acquire(name string) (*Profile, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(m.root, "locks", name+".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, ErrBusy
		}
		return nil, err
	}
	p, err := m.Read(name)
	if err != nil {
		syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		f.Close()
		return nil, err
	}
	p.lock = f
	p.readOnly = false
	return p, nil
}
func (m *Manager) Delete(name string) error {
	p, err := m.Acquire(name)
	if err != nil {
		return err
	}
	defer p.Close()
	if err := p.store.Delete(); err != nil {
		return err
	}
	return os.Remove(m.path(name))
}
func (m *Manager) List() ([]Info, error) {
	entries, err := os.ReadDir(filepath.Join(m.root, "profiles"))
	if err != nil {
		return nil, err
	}
	out := make([]Info, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		name := entry.Name()[:len(entry.Name())-5]
		p, err := m.Read(name)
		if err != nil {
			return nil, err
		}
		ok, err := p.store.Exists()
		if err != nil {
			return nil, err
		}
		out = append(out, Info{Name: name, Provider: p.Provider, Authenticated: ok})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}
func (p *Profile) Load() ([]byte, error) { return p.store.Load() }
func (p *Profile) Save(data []byte) error {
	if p.readOnly || p.lock == nil {
		return errors.New("profile is read-only or closed")
	}
	return p.store.Save(data)
}
func (p *Profile) Close() error {
	if p.lock == nil {
		return nil
	}
	err := syscall.Flock(int(p.lock.Fd()), syscall.LOCK_UN)
	err2 := p.lock.Close()
	p.lock = nil
	if err != nil {
		return err
	}
	return err2
}
