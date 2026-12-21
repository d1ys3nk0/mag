// Package affinity persists conversation bindings without storing identifiers in filenames.
package affinity

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

type Binding struct {
	Subscription string `json:"subscription"`
	Account      string `json:"account"`
}
type Store struct{ dir string }

func New(root string) *Store { return &Store{dir: filepath.Join(root, "affinity")} }
func (s *Store) path(group, id string) string {
	sum := sha256.Sum256([]byte(group + "\x00" + id))
	return filepath.Join(s.dir, hex.EncodeToString(sum[:])+".json")
}
func (s *Store) Get(group, id string) (Binding, bool, error) {
	var b Binding
	data, err := os.ReadFile(s.path(group, id))
	if errors.Is(err, os.ErrNotExist) {
		return b, false, nil
	}
	if err != nil {
		return b, false, err
	}
	if err = json.Unmarshal(data, &b); err != nil || b.Subscription == "" || b.Account == "" {
		return Binding{}, false, errors.New("invalid affinity binding")
	}
	return b, true, nil
}

// Put creates a binding without replacing an existing binding.
func (s *Store) Put(group, id string, b Binding) error {
	if b.Subscription == "" || b.Account == "" {
		return errors.New("invalid affinity binding")
	}
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return err
	}
	data, err := json.Marshal(b)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(s.dir, ".binding-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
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
	if err = os.Link(f.Name(), s.path(group, id)); err != nil {
		return err
	}
	dir, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
