// Package credential stores subscription credentials separately from profiles.
package credential

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/zalando/go-keyring"
)

// Store holds the secret and its persistent backend selection for one profile.
type Store struct{ dir, name, key string }

func New(root, name string) *Store {
	sum := sha256.Sum256([]byte(root))
	return &Store{dir: filepath.Join(root, "credentials"), name: name, key: hex.EncodeToString(sum[:]) + ":" + name}
}

func (s *Store) marker() string { return filepath.Join(s.dir, s.name+".backend") }
func (s *Store) secret() string { return filepath.Join(s.dir, s.name+".json") }
func (s *Store) backend() (string, error) {
	b, err := os.ReadFile(s.marker())
	if err != nil {
		return "", err
	}
	switch string(b) {
	case "file", "keyring":
		return string(b), nil
	default:
		return "", errors.New("invalid credential backend")
	}
}
func (s *Store) Exists() (bool, error) {
	_, err := s.backend()
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (s *Store) Load() ([]byte, error) {
	backend, err := s.backend()
	if err != nil {
		return nil, err
	}
	if backend == "file" {
		return os.ReadFile(s.secret())
	}
	value, err := keyring.Get("stp", s.key)
	if errors.Is(err, keyring.ErrNotFound) {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, fmt.Errorf("load credentials from system keyring: %w", err)
	}
	return []byte(value), nil
}

func (s *Store) Save(data []byte) error {
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return err
	}
	backend, err := s.backend()
	fresh := errors.Is(err, os.ErrNotExist)
	if err != nil && !fresh {
		return err
	}
	if fresh {
		switch os.Getenv("STP_CREDENTIAL_STORE") {
		case "file":
			backend = "file"
		case "", "keyring":
			backend = "keyring"
		default:
			return errors.New("STP_CREDENTIAL_STORE must be file or keyring")
		}
	}
	if backend == "keyring" {
		err = keyring.Set("stp", s.key, string(data))
		if err != nil && fresh && runtime.GOOS == "linux" && os.Getenv("STP_CREDENTIAL_STORE") == "" {
			backend = "file"
		} else if err != nil {
			return fmt.Errorf("save credentials to system keyring: %w", err)
		}
	}
	if backend == "file" {
		if err := writeAtomic(s.secret(), data); err != nil {
			return err
		}
	}
	if fresh {
		if err := writeAtomic(s.marker(), []byte(backend)); err != nil {
			return err
		}
	}
	return nil
}
func (s *Store) Delete() error {
	backend, err := s.backend()
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if backend == "keyring" {
		err = keyring.Delete("stp", s.key)
		if err != nil && !errors.Is(err, keyring.ErrNotFound) {
			return fmt.Errorf("delete credentials from system keyring: %w", err)
		}
	} else {
		err = os.Remove(s.secret())
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	err = os.Remove(s.marker())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
func writeAtomic(path string, data []byte) (err error) {
	f, err := os.CreateTemp(filepath.Dir(path), ".stp-*")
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
	if err = os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
