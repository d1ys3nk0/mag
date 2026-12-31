// Package clientkey stores scoped MAG client keys independently of subscription credentials.
package clientkey

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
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
	ID           string     `json:"id"`
	Name         string     `json:"name"`
	Groups       []string   `json:"groups"`
	Models       []string   `json:"models"`
	Services     []string   `json:"services"`
	GroupsDeny   []string   `json:"groups_deny,omitempty"`
	ModelsDeny   []string   `json:"models_deny,omitempty"`
	ServicesDeny []string   `json:"services_deny,omitempty"`
	OwnerID      string     `json:"owner_id,omitempty"`
	Service      bool       `json:"service,omitempty"`
	LegacyGroup  string     `json:"legacy_group,omitempty"`
	Budget       string     `json:"budget_id,omitempty"`
	RotatedFrom  string     `json:"rotated_from,omitempty"`
	CreatedAt    *time.Time `json:"created_at"`
	ExpiresAt    *time.Time `json:"expires_at"`
	RevokedAt    *time.Time `json:"revoked_at"`
	Blocked      bool       `json:"blocked,omitempty"`
	Revoked      bool       `json:"revoked,omitempty"`

	userPermissions *Permissions
}

// UserID retains every existing owner namespace, including ownerless keys.
func (k Key) UserID() string {
	if k.OwnerID != "" || k.ID == "" {
		return k.OwnerID
	}
	return "legacy:" + k.BudgetID()
}

// BudgetID identifies all credentials in one rotation chain.
func (k Key) BudgetID() string {
	if k.Budget != "" {
		return k.Budget
	}
	return k.ID
}

func (k Key) Permissions() Permissions {
	return Permissions{Filter{k.Groups, k.GroupsDeny}, Filter{k.Models, k.ModelsDeny}, Filter{k.Services, k.ServicesDeny}}
}

func (k Key) EffectivePermissions() Permissions {
	p := k.Permissions()
	if k.userPermissions == nil {
		return p
	}
	return p.Intersect(*k.userPermissions)
}

func (k *Key) setPermissions(p Permissions) {
	k.Groups, k.GroupsDeny = p.Groups.Only, p.Groups.Deny
	k.Models, k.ModelsDeny = p.Models.Only, p.Models.Deny
	k.Services, k.ServicesDeny = p.Services.Only, p.Services.Deny
}

func (k Key) Status(now time.Time) string {
	switch {
	case k.Revoked:
		return "revoked"
	case k.Blocked:
		return "blocked"
	case k.ExpiresAt != nil && !k.ExpiresAt.After(now):
		return "expired"
	default:
		return "active"
	}
}

type Grant struct {
	Groups   []string
	Models   []string
	Services []string
}

func (g Grant) permissions() Permissions {
	return Permissions{Groups: Filter{Only: g.Groups}, Models: Filter{Only: g.Models}, Services: Filter{Only: g.Services}}
}

type record struct {
	Key
	Hash            string `json:"sha256"`
	LiteLLMInstance string `json:"litellm_instance,omitempty"`
	VerifiedUserID  string `json:"verified_user_id,omitempty"`
}

func (r Registry) Create(name string, groups []string) (Key, string, error) {
	return r.CreateScoped(name, Grant{Groups: groups}, false, "")
}

func (r Registry) CreateService(name string, groups []string, legacyGroup string) (Key, string, error) {
	return r.CreateScoped(name, Grant{Groups: groups}, true, legacyGroup)
}

// CreateScoped creates a separate user and first credential for internal callers.
func (r Registry) CreateScoped(name string, grant Grant, service bool, legacyGroup string) (Key, string, error) {
	return r.issue("", func(data *registryData) (record, error) {
		user := User{ID: rand.Text(), CreatedAt: nowUTC()}
		user.Name = data.uniqueName(strings.TrimSpace(name))
		data.Users = append(data.Users, user)
		return issueFor(data, user, name, grant.permissions(), service, legacyGroup)
	})
}

func (r Registry) IssueOwned(owner, name string, grant Grant) (Key, string, error) {
	return r.issue("", func(data *registryData) (record, error) {
		user, err := data.userByID(owner)
		if err != nil {
			return record{}, err
		}
		return issueFor(data, *user, name, grant.permissions(), false, "")
	})
}

func (r Registry) IssueUser(username, name string, p Permissions, service bool, legacyGroup, prefix string) (Key, string, error) {
	return r.issue(prefix, func(data *registryData) (record, error) {
		user, err := data.userByName(username)
		if err != nil {
			return record{}, err
		}
		return issueFor(data, *user, name, p, service, legacyGroup)
	})
}

func issueFor(data *registryData, user User, name string, p Permissions, service bool, legacyGroup string) (record, error) {
	if user.DeletedAt != nil {
		return record{}, errors.New("user is deleted")
	}
	for _, existing := range data.Keys {
		if legacyGroup != "" && existing.LegacyGroup == legacyGroup && existing.Status(time.Now()) == "active" {
			return record{}, errors.New("legacy group already has a service credential")
		}
	}
	key := Key{Name: strings.TrimSpace(name), OwnerID: user.ID, Service: service, LegacyGroup: legacyGroup}
	key.setPermissions(p)
	return record{Key: key}, nil
}

// Replace issues a second credential for the same owner, scopes and budget.
func (r Registry) Replace(id, prefix string) (Key, string, error) {
	return r.issue(prefix, func(data *registryData) (record, error) {
		old, err := data.key(id)
		if err != nil || old.Status(time.Now()) != "active" {
			return record{}, errors.New("no active key with that ID")
		}
		key := old.Key
		key.Budget = old.BudgetID()
		key.RotatedFrom = id
		return record{Key: key}, nil
	})
}

func (r Registry) issue(prefix string, claim func(*registryData) (record, error)) (Key, string, error) {
	for _, c := range prefix {
		if !('0' <= c && c <= '9' || 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z') {
			return Key{}, "", errors.New("key prefix may contain only ASCII letters and digits")
		}
	}
	var issued record
	var secret string
	err := r.update(func(data *registryData) error {
		var err error
		issued, err = claim(data)
		if err != nil {
			return err
		}
		issued.ID, issued.CreatedAt = rand.Text(), nowUTC()
		if issued.Budget == "" {
			issued.Budget = issued.ID
		}
		if !validKey(issued.Key) {
			return errors.New("key requires a valid name, unique scopes and one group for legacy service routing")
		}
		if _, err := data.key(issued.ID); err == nil {
			return errors.New("duplicate key ID; retry creation")
		}
		var entropy [32]byte
		rand.Read(entropy[:])
		// big.Int uses 0–9, a–z, A–Z for base 62. Keep leading zero digits.
		digits := new(big.Int).SetBytes(entropy[:]).Text(62)
		secret = prefix + strings.Repeat("0", 43-len(digits)) + digits
		hash := sha256.Sum256([]byte(secret))
		issued.Hash = hex.EncodeToString(hash[:])
		data.Keys = append(data.Keys, issued)
		return nil
	})
	if err != nil {
		return Key{}, "", err
	}
	return issued.Key, secret, nil
}

func (r Registry) Key(id string) (Key, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := r.load(ctx)
	if err != nil {
		return Key{}, err
	}
	rec, err := data.key(id)
	if err != nil {
		return Key{}, err
	}
	return data.effectiveKey(*rec), nil
}

func (r Registry) UpdateKey(id, name string, change func(*Permissions)) error {
	return r.update(func(data *registryData) error {
		rec, err := data.key(id)
		if err != nil {
			return err
		}
		p := rec.Permissions()
		change(&p)
		if rec.LegacyGroup != "" && !slices.Equal(rec.Groups, p.Groups.Only) {
			return errors.New("legacy routing requires the original group scope")
		}
		rec.setPermissions(p)
		if name != "" {
			rec.Name = strings.TrimSpace(name)
		}
		if !validKey(rec.Key) {
			return errors.New("invalid key permissions or name")
		}
		return nil
	})
}

func (r Registry) List() ([]Key, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return r.ListContext(ctx)
}

func (r Registry) ListContext(ctx context.Context) ([]Key, error) {
	data, err := r.load(ctx)
	if err != nil {
		return nil, err
	}
	keys := make([]Key, 0, len(data.Keys))
	now := time.Now()
	for _, rec := range data.Keys {
		if rec.Status(now) == "active" {
			keys = append(keys, rec.Key)
		}
	}
	return keys, nil
}

// UserKeys returns all credentials associated with the user, including retired keys.
func (r Registry) UserKeys(userID string) ([]Key, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := r.load(ctx)
	if err != nil {
		return nil, err
	}
	keys := make([]Key, 0)
	for _, rec := range data.Keys {
		if rec.UserID() == userID {
			keys = append(keys, data.effectiveKey(rec))
		}
	}
	return keys, nil
}

func (r Registry) Revoke(id string) error {
	return r.update(func(data *registryData) error {
		if rec, err := data.key(id); err == nil {
			rec.revoke()
		}
		return nil
	})
}

func (r *record) revoke() {
	if !r.Revoked {
		r.Revoked = true
		r.RevokedAt = nowUTC()
	}
}

func (r Registry) Authorize(secret, group string) (string, error) {
	key, err := r.Authenticate(secret, group)
	return key.ID, err
}

// Authenticate admits a credential using the latest published grant.
func (r Registry) Authenticate(secret, group string) (Key, error) {
	key, err := r.AuthenticateCredential(secret)
	if err != nil || !key.EffectivePermissions().Groups.Allows(group) {
		return Key{}, err
	}
	return key, nil
}

// AuthenticateCredential returns identity and effective permissions before a URL
// group is checked, so a valid credential's group denial can be attributed.
func (r Registry) AuthenticateCredential(secret string) (Key, error) {
	if secret == "" {
		return Key{}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data, err := r.load(ctx)
	if err != nil {
		return Key{}, err
	}
	hash := sha256.Sum256([]byte(secret))
	encoded := []byte(hex.EncodeToString(hash[:]))
	now := time.Now()
	for _, rec := range data.Keys {
		if rec.Status(now) == "active" &&
			subtle.ConstantTimeCompare([]byte(rec.Hash), encoded) == 1 {
			return data.effectiveKey(rec), nil
		}
	}
	return Key{}, nil
}

func validName(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && !strings.ContainsFunc(s, unicode.IsControl)
}

func validKey(key Key) bool {
	if key.ID == "" || !validName(strings.TrimSpace(key.Name)) || strings.ContainsFunc(key.Name, unicode.IsControl) || key.Service && key.OwnerID == "" {
		return false
	}
	if key.LegacyGroup != "" && (!key.Service || len(key.Groups) != 1 || strings.ContainsFunc(key.LegacyGroup, unicode.IsControl)) {
		return false
	}
	return key.Permissions().valid()
}

func validScopes(scopes []string) bool {
	seen := make(map[string]bool, len(scopes))
	for _, scope := range scopes {
		if !validName(scope) || seen[scope] {
			return false
		}
		seen[scope] = true
	}
	return true
}

func (r Registry) update(change func(*registryData) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	store, closeStore, err := r.openStore()
	if err != nil {
		return err
	}
	defer closeStore()
	return store.Update(ctx, registryNamespace, registryKey, func(raw []byte) ([]byte, error) {
		data, err := decodeRegistry(raw)
		if err != nil {
			return nil, err
		}
		if err := change(&data); err != nil {
			return nil, err
		}
		return json.Marshal(data)
	})
}
