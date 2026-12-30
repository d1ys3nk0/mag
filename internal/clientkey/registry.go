// Package clientkey stores scoped MAG client keys independently of subscription credentials.
package clientkey

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/d1ys3nk0/mag/internal/state"
)

const registryNamespace = "client-keys"
const registryKey = "grants"

type Registry struct {
	root  string
	store *state.Store
}

// Open retains the state directory, with no cached grant or open file.
func Open(root string) Registry { return Registry{root: root} }

// FromStore reuses the service's state connection pool.
func FromStore(root string, store *state.Store) Registry {
	return Registry{root: root, store: store}
}

func (r Registry) postgres() bool {
	if r.store != nil {
		return r.store.Postgres
	}
	return os.Getenv("MAG_DATABASE_URL") != ""
}

func (r Registry) openStore() (*state.Store, func(), error) {
	if r.store != nil {
		return r.store, func() {}, nil
	}
	store, err := state.Open(r.root)
	if err != nil {
		return nil, nil, err
	}
	return store, func() { _ = store.Close() }, nil
}

type Key struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Groups      []string `json:"groups"`
	Models      []string `json:"models"`
	Services    []string `json:"services"`
	OwnerID     string   `json:"owner_id,omitempty"`
	Service     bool     `json:"service,omitempty"`
	LegacyGroup string   `json:"legacy_group,omitempty"`
}

// Grant scopes a credential independently of the owner's other credentials.
type Grant struct {
	Groups   []string
	Models   []string
	Services []string
}

func (g Grant) key(name, owner string) Key {
	groups := slices.Clone(g.Groups)
	slices.Sort(groups)
	return Key{Name: strings.TrimSpace(name), OwnerID: owner, Groups: groups,
		Models: slices.Clone(g.Models), Services: slices.Clone(g.Services)}
}

type record struct {
	Key
	Hash            string     `json:"sha256"`
	LiteLLMInstance string     `json:"litellm_instance,omitempty"`
	VerifiedUserID  string     `json:"verified_user_id,omitempty"`
	ExpiresAt       *time.Time `json:"expires_at,omitempty"`
	Blocked         bool       `json:"blocked,omitempty"`
	Revoked         bool       `json:"revoked,omitempty"`
}

func (r record) active(now time.Time) bool {
	return !r.Revoked && !r.Blocked && (r.ExpiresAt == nil || r.ExpiresAt.After(now))
}

func (r Registry) Create(name string, groups []string) (Key, string, error) {
	return r.CreateScoped(name, Grant{Groups: groups}, false, "")
}

func (r Registry) CreateService(name string, groups []string, legacyGroup string) (Key, string, error) {
	return r.CreateScoped(name, Grant{Groups: groups}, true, legacyGroup)
}

// CreateScoped creates a new owner and issues its first credential.
func (r Registry) CreateScoped(name string, grant Grant, service bool, legacyGroup string) (Key, string, error) {
	key := grant.key(name, rand.Text())
	key.Service, key.LegacyGroup = service, legacyGroup
	return r.issue(func(records []record) (record, error) {
		for _, existing := range records {
			if legacyGroup != "" && existing.LegacyGroup == legacyGroup && existing.active(time.Now()) {
				return record{}, errors.New("legacy group already has a service owner")
			}
		}
		return record{Key: key}, nil
	})
}

// IssueOwned gives a personal owner another independently scoped credential.
func (r Registry) IssueOwned(owner, name string, grant Grant) (Key, string, error) {
	return r.issue(func(records []record) (record, error) {
		if !personalOwner(records, owner) {
			return record{}, errors.New("no personal owner with that ID")
		}
		return record{Key: grant.key(name, owner)}, nil
	})
}

func personalOwner(records []record, owner string) bool {
	return owner != "" && slices.ContainsFunc(records, func(rec record) bool {
		return rec.OwnerID == owner && !rec.Service
	})
}

// Replace issues a second credential for the same owner and scopes. Revoke
// the previous credential through RevokeManaged after switching the client.
func (r Registry) Replace(id string) (Key, string, error) {
	return r.issue(func(records []record) (record, error) {
		for _, old := range records {
			if old.ID == id && old.active(time.Now()) {
				if old.OwnerID == "" {
					return record{}, errors.New("legacy key has no owner; issue a new key and revoke the legacy key")
				}
				return record{Key: old.Key, ExpiresAt: old.ExpiresAt}, nil
			}
		}
		return record{}, errors.New("no active key with that ID")
	})
}

func (r Registry) issue(claim func([]record) (record, error)) (Key, string, error) {
	var issued record
	var secret string
	err := r.update(func(records []record) ([]record, error) {
		var err error
		issued, err = claim(records)
		if err != nil {
			return nil, err
		}
		issued.ID = rand.Text()
		if !validKey(issued.Key) {
			return nil, errors.New("key requires a valid name, unique scopes and one group for legacy service routing")
		}
		if slices.ContainsFunc(records, func(existing record) bool { return existing.ID == issued.ID }) {
			return nil, errors.New("duplicate key ID; retry creation")
		}
		var entropy [32]byte
		rand.Read(entropy[:])
		secret = "mag_" + issued.ID + "." + hex.EncodeToString(entropy[:])
		hash := sha256.Sum256([]byte(secret))
		issued.Hash = hex.EncodeToString(hash[:])
		return append(records, issued), nil
	})
	if err != nil {
		return Key{}, "", err
	}
	return issued.Key, secret, nil
}

func (r Registry) List() ([]Key, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return r.ListContext(ctx)
}

func (r Registry) ListContext(ctx context.Context) ([]Key, error) {
	records, err := r.load(ctx)
	if err != nil {
		return nil, err
	}
	keys := make([]Key, 0, len(records))
	now := time.Now()
	for _, record := range records {
		if record.active(now) {
			keys = append(keys, record.Key)
		}
	}
	return keys, nil
}

func (r Registry) Revoke(id string) error {
	return r.update(func(records []record) ([]record, error) {
		for i, record := range records {
			if record.ID == id {
				records[i].Revoked = true
				break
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if secret == "" {
		return Key{}, nil
	}
	prefix, _, _ := strings.Cut(secret, ".")
	records, err := r.load(ctx)
	if err != nil {
		return Key{}, err
	}
	hash := sha256.Sum256([]byte(secret))
	encoded := []byte(hex.EncodeToString(hash[:]))
	now := time.Now()
	for _, record := range records {
		if record.active(now) && (record.LiteLLMInstance != "" || prefix == "mag_"+record.ID) &&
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
	return validScopes(key.Groups) && validScopes(key.Models) && validScopes(key.Services)
}

func validScopes(scopes []string) bool {
	seen := make(map[string]bool, len(scopes))
	for _, scope := range scopes {
		if strings.TrimSpace(scope) != scope || scope == "" || strings.ContainsFunc(scope, unicode.IsControl) || seen[scope] {
			return false
		}
		seen[scope] = true
	}
	return true
}

func (r Registry) load(ctx context.Context) ([]record, error) {
	store, closeStore, err := r.openStore()
	if err != nil {
		return nil, err
	}
	defer closeStore()
	raw, err := store.Get(ctx, registryNamespace, registryKey)
	if err != nil {
		return nil, err
	}
	return decodeRegistry(raw)
}

func decodeRegistry(raw []byte) ([]record, error) {
	if raw == nil {
		return []record{}, nil
	}
	invalid := errors.New("invalid key registry")
	var records []record
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&records); err != nil || records == nil {
		return nil, invalid
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, invalid
	}
	seen := make(map[string]bool, len(records))
	hashes := make(map[string]bool, len(records))
	for i := range records {
		rec := &records[i]
		decoded, err := hex.DecodeString(rec.Hash)
		rec.Hash = strings.ToLower(rec.Hash)
		if !validKey(rec.Key) || seen[rec.ID] || hashes[rec.Hash] || err != nil || len(decoded) != sha256.Size {
			return nil, invalid
		}
		seen[rec.ID] = true
		hashes[rec.Hash] = true
	}
	return records, nil
}

func (r Registry) update(change func([]record) ([]record, error)) error {
	store, closeStore, err := r.openStore()
	if err != nil {
		return err
	}
	defer closeStore()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return store.Update(ctx, registryNamespace, registryKey, func(raw []byte) ([]byte, error) {
		records, err := decodeRegistry(raw)
		if err != nil {
			return nil, err
		}
		records, err = change(records)
		if err != nil {
			return nil, err
		}
		return json.Marshal(records)
	})
}
