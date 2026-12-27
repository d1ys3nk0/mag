// Package clientkey stores scoped MAG client keys independently of subscription credentials.
package clientkey

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"unicode"

	"golang.org/x/sys/unix"
)

const registryFile = "client-keys.json"

type Registry struct {
	root string
}

// Open retains the state directory, with no cached grant or open file.
func Open(root string) Registry { return Registry{root: root} }

type Key struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Groups      []string `json:"groups"`
	OwnerID     string   `json:"owner_id,omitempty"`
	Service     bool     `json:"service,omitempty"`
	LegacyGroup string   `json:"legacy_group,omitempty"`
}

type record struct {
	Key
	Hash string `json:"sha256"`
}

func (r Registry) Create(name string, groups []string) (Key, string, error) {
	return r.create(name, groups, false, "")
}

func (r Registry) CreateService(name string, groups []string, legacyGroup string) (Key, string, error) {
	return r.create(name, groups, true, legacyGroup)
}

func (r Registry) create(name string, groups []string, service bool, legacyGroup string) (Key, string, error) {
	groups = slices.Clone(groups)
	slices.Sort(groups)
	key := Key{Name: strings.TrimSpace(name), Groups: groups, OwnerID: rand.Text(), Service: service, LegacyGroup: legacyGroup}
	return r.issue(func(records []record) (Key, error) {
		for _, existing := range records {
			if legacyGroup != "" && existing.LegacyGroup == legacyGroup {
				return Key{}, errors.New("legacy group already has a service owner")
			}
		}
		return key, nil
	})
}

// Replace issues a second credential for the same owner and scopes. Revoke
// the previous credential through RevokeManaged after switching the client.
func (r Registry) Replace(id string) (Key, string, error) {
	return r.issue(func(records []record) (Key, error) {
		for _, old := range records {
			if old.ID == id {
				if old.OwnerID == "" {
					return Key{}, errors.New("legacy key has no owner; issue a new key and revoke the legacy key")
				}
				return old.Key, nil
			}
		}
		return Key{}, errors.New("no active key with that ID")
	})
}

func (r Registry) issue(claim func([]record) (Key, error)) (Key, string, error) {
	if err := os.MkdirAll(r.root, 0700); err != nil {
		return Key{}, "", err
	}
	var key Key
	var secret string
	err := r.update(func(records []record) ([]record, error) {
		var err error
		key, err = claim(records)
		if err != nil {
			return nil, err
		}
		key.ID = rand.Text()
		if !validKey(key) {
			return nil, errors.New("key requires a valid name, unique group scopes and one scope for legacy service routing")
		}
		if len(records) == 0 {
			if err := r.syncStatePath(); err != nil {
				return nil, err
			}
		}
		for _, existing := range records {
			if existing.ID == key.ID {
				return nil, errors.New("duplicate key ID; retry creation")
			}
		}
		var entropy [32]byte
		rand.Read(entropy[:])
		secret = "mag_" + key.ID + "." + hex.EncodeToString(entropy[:])
		hash := sha256.Sum256([]byte(secret))
		return append(records, record{Key: key, Hash: hex.EncodeToString(hash[:])}), nil
	})
	if err != nil {
		return Key{}, "", err
	}
	return key, secret, nil
}

func (r Registry) List() ([]Key, error) {
	records, err := r.load()
	if err != nil {
		return nil, err
	}
	keys := make([]Key, 0, len(records))
	for _, record := range records {
		keys = append(keys, record.Key)
	}
	return keys, nil
}

func (r Registry) Revoke(id string) error {
	return r.update(func(records []record) ([]record, error) {
		for i, record := range records {
			if record.ID == id {
				return slices.Delete(records, i, i+1), nil
			}
		}
		return records, nil
	})
}

func (r Registry) Authorize(secret, group string) (string, error) {
	key, err := r.Authenticate(secret, group)
	return key.ID, err
}

// Authenticate admits a credential using the latest published grant.
func (r Registry) Authenticate(secret, group string) (Key, error) {
	prefix, _, ok := strings.Cut(secret, ".")
	if !ok || !strings.HasPrefix(prefix, "mag_") {
		return Key{}, nil
	}
	records, err := r.load()
	if err != nil {
		return Key{}, err
	}
	hash := sha256.Sum256([]byte(secret))
	encoded := []byte(hex.EncodeToString(hash[:]))
	for _, record := range records {
		if record.ID == strings.TrimPrefix(prefix, "mag_") &&
			subtle.ConstantTimeCompare([]byte(record.Hash), encoded) == 1 &&
			slices.Contains(record.Groups, group) {
			return record.Key, nil
		}
	}
	return Key{}, nil
}

func validKey(key Key) bool {
	if key.ID == "" || strings.TrimSpace(key.Name) == "" || strings.ContainsFunc(key.Name, unicode.IsControl) || len(key.Groups) == 0 {
		return false
	}
	if key.Service && key.OwnerID == "" {
		return false
	}
	if key.LegacyGroup != "" && (!key.Service || len(key.Groups) != 1 || strings.ContainsFunc(key.LegacyGroup, unicode.IsControl)) {
		return false
	}
	seen := make(map[string]bool, len(key.Groups))
	for _, group := range key.Groups {
		if group == "" || seen[group] {
			return false
		}
		seen[group] = true
	}
	return true
}

func (r Registry) load() ([]record, error) {
	path := filepath.Join(r.root, registryFile)
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		return []record{}, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("key registry must be an owner-only regular file")
	}
	invalid := errors.New("invalid key registry")
	var records []record
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&records); err != nil || records == nil {
		return nil, invalid
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, invalid
	}
	seen := make(map[string]bool, len(records))
	for _, rec := range records {
		decoded, err := hex.DecodeString(rec.Hash)
		if !validKey(rec.Key) || seen[rec.ID] || err != nil || len(decoded) != sha256.Size {
			return nil, invalid
		}
		seen[rec.ID] = true
	}
	return records, nil
}

func (r Registry) update(change func([]record) ([]record, error)) error {
	lock, err := os.OpenFile(filepath.Join(r.root, registryFile+".lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	// Closing the lock descriptor releases it after publication and sync.
	records, err := r.load()
	if err != nil {
		return err
	}
	records, err = change(records)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(r.root, ".client-keys-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err := json.NewEncoder(f).Encode(records); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(r.root, registryFile)); err != nil {
		return err
	}
	return syncDir(r.root)
}

// Creation may race another process creating the same hierarchy. Also sync
// directories that already exist because the other process may not have
// synced their parent entries.
func (r Registry) syncStatePath() error {
	path, err := filepath.EvalSymlinks(r.root)
	if err != nil {
		return err
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return err
	}
	for parent := filepath.Dir(path); parent != path; parent = filepath.Dir(path) {
		err := syncDir(parent)
		if errors.Is(err, os.ErrPermission) && errors.Is(unix.Faccessat(unix.AT_FDCWD, parent, unix.W_OK, unix.AT_EACCESS), unix.EACCES) {
			// A traversal-only ancestor without effective write access is an
			// existing boundary. This operator cannot have added its child.
			return nil
		}
		if err != nil {
			return err
		}
		path = parent
	}
	return nil
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
