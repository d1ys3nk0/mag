// Package credential stores subscription credentials separately from profiles.
package credential

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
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

// Keyring stores only a 32-byte encryption key. The encrypted credential is
// atomically replaced on disk so large Codex tokens fit macOS Keychain limits.

func (s *Store) loadKey(service string) ([]byte, error) {
	value, err := keyring.Get(service, s.key)
	if errors.Is(err, keyring.ErrNotFound) {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, fmt.Errorf("load credentials key from system keyring: %w", err)
	}
	key, err := base64.StdEncoding.DecodeString(value)
	if err != nil || len(key) != 32 {
		return nil, errors.New("invalid credentials key in system keyring")
	}
	return key, nil
}

func (s *Store) Load() ([]byte, error) { return s.load("mag") }

func (s *Store) load(service string) ([]byte, error) {
	backend, err := s.backend()
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(s.secret())
	if err != nil {
		return nil, err
	}
	if backend == "file" {
		return data, nil
	}
	key, err := s.loadKey(service)
	if err != nil {
		return nil, err
	}
	aead, err := makeAEAD(key)
	if err != nil {
		return nil, err
	}
	if len(data) < aead.NonceSize() {
		return nil, errors.New("invalid encrypted credentials")
	}
	plain, err := aead.Open(nil, data[:aead.NonceSize()], data[aead.NonceSize():], nil)
	if err != nil {
		return nil, errors.New("cannot decrypt stored credentials")
	}
	return plain, nil
}

func makeAEAD(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func headlessLinux() bool {
	return runtime.GOOS == "linux" && os.Getenv("DBUS_SESSION_BUS_ADDRESS") == "" && os.Getenv("DISPLAY") == "" && os.Getenv("WAYLAND_DISPLAY") == ""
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
		switch os.Getenv("MAG_CREDENTIAL_STORE") {
		case "file":
			backend = "file"
		case "", "keyring":
			backend = "keyring"
		default:
			return errors.New("MAG_CREDENTIAL_STORE must be file or keyring")
		}
	}
	if backend == "keyring" {
		var key []byte
		if fresh {
			key = make([]byte, 32)
			if _, err := io.ReadFull(rand.Reader, key); err != nil {
				return err
			}
			err = keyring.Set("mag", s.key, base64.StdEncoding.EncodeToString(key))
			if err != nil && headlessLinux() && os.Getenv("MAG_CREDENTIAL_STORE") == "" {
				backend = "file"
			} else if err != nil {
				return fmt.Errorf("save credentials key to system keyring: %w", err)
			}
		} else {
			key, err = s.loadKey("mag")
			if err != nil {
				return err
			}
		}
		if backend == "keyring" {
			aead, err := makeAEAD(key)
			if err != nil {
				if fresh {
					_ = keyring.Delete("mag", s.key)
				}
				return err
			}
			nonce := make([]byte, aead.NonceSize())
			if _, err = io.ReadFull(rand.Reader, nonce); err != nil {
				if fresh {
					_ = keyring.Delete("mag", s.key)
				}
				return err
			}
			data = aead.Seal(nonce, nonce, data, nil)
		}
	}
	if err := writeAtomic(s.secret(), data); err != nil {
		if fresh {
			cleanupErr := removeRegular(s.secret())
			if backend == "keyring" {
				cleanupErr = errors.Join(cleanupErr, keyring.Delete("mag", s.key))
			}
			return errors.Join(err, cleanupErr)
		}
		return err
	}
	if fresh {
		if err := writeAtomic(s.marker(), []byte(backend)); err != nil {
			cleanupErr := errors.Join(removeRegular(s.secret()), removeRegular(s.marker()))
			if backend == "keyring" {
				cleanupErr = errors.Join(cleanupErr, keyring.Delete("mag", s.key))
			}
			return errors.Join(err, cleanupErr)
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
		err = keyring.Delete("mag", s.key)
		if err != nil && !errors.Is(err, keyring.ErrNotFound) {
			return fmt.Errorf("delete credentials key from system keyring: %w", err)
		}
	}
	if err = os.Remove(s.secret()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err = os.Remove(s.marker()); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func writeAtomic(path string, data []byte) error {
	return writeMode(path, data, 0600, ".mag-*", os.Rename)
}

func writeMode(path string, data []byte, mode os.FileMode, pattern string, publish func(string, string) error) error {
	f, err := os.CreateTemp(filepath.Dir(path), pattern)
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	defer f.Close()
	if err = f.Chmod(mode); err != nil {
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
	if err = publish(tmp, path); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

func removeRegular(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return nil
	}
	return os.Remove(path)
}
