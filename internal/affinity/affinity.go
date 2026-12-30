// Package affinity persists conversation bindings without storing identifiers in filenames.
package affinity

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"time"

	"github.com/d1ys3nk0/mag/internal/state"
)

type Binding struct {
	Subscription string `json:"subscription"`
	Account      string `json:"account"`
}
type Store struct {
	root string
	db   *state.Store
}

func New(root string) *Store { return &Store{root: root} }

func FromStore(db *state.Store) *Store { return &Store{db: db} }

func (s *Store) withStore(fn func(*state.Store) error) error {
	if s.db != nil {
		return fn(s.db)
	}
	db, err := state.Open(s.root)
	if err != nil {
		return err
	}
	defer db.Close()
	return fn(db)
}

func (s *Store) Get(group, id string) (Binding, bool, error) {
	var b Binding
	var found bool
	err := s.withStore(func(db *state.Store) error {
		data, err := db.Get(context.Background(), "affinity-binding", hashID(group, id))
		if err != nil || data == nil {
			return err
		}
		if json.Unmarshal(data, &b) != nil || b.Subscription == "" || b.Account == "" {
			return errors.New("invalid affinity binding")
		}
		found = true
		return nil
	})
	return b, found, err
}

// Put creates a binding without replacing an existing binding.
func (s *Store) Put(group, id string, b Binding) error {
	if b.Subscription == "" || b.Account == "" {
		return errors.New("invalid affinity binding")
	}
	return s.withStore(func(db *state.Store) error {
		return db.Update(context.Background(), "affinity-binding", hashID(group, id), func(raw []byte) ([]byte, error) {
			if raw != nil {
				return nil, os.ErrExist
			}
			return json.Marshal(b)
		})
	})
}

// ErrConflict reports an ambiguous or incompatible conversation identity.
var ErrConflict = errors.New("conflicting affinity identities")

type sessionBinding struct {
	Standalone *Binding `json:"standalone,omitempty"`
	Threads    []string `json:"threads,omitempty"`
}
type keyBinding struct {
	Binding
	Pending    bool   `json:"pending,omitempty"`
	Generation uint64 `json:"generation,omitempty"`
}
type groupBindings struct {
	Keys     map[string]keyBinding     `json:"keys,omitempty"`
	Threads  map[string]Binding        `json:"threads"`
	Sessions map[string]sessionBinding `json:"sessions"`
}

func hashID(kind, id string) string {
	sum := sha256.Sum256([]byte(kind + "\x00" + id))
	return hex.EncodeToString(sum[:])
}

// Reconcile atomically resolves or creates a binding and associates supplied identities.
// selectBinding validates an existing binding or selects a new one when passed nil.
func (s *Store) Reconcile(group, thread, session string, selectBinding func(*Binding) (Binding, error)) (Binding, error) {
	return s.ReconcileContext(context.Background(), group, thread, session, selectBinding)
}

// ReconcileContext stops canceled work while waiting for the group lock.
func (s *Store) ReconcileContext(ctx context.Context, group, thread, session string, selectBinding func(*Binding) (Binding, error)) (Binding, error) {
	return s.reconcile(ctx, group, "", thread, session, selectBinding)
}

func (s *Store) ReconcileOwner(ctx context.Context, group, owner, thread, session string, selectBinding func(*Binding) (Binding, error)) (Binding, error) {
	if owner == "" {
		return Binding{}, errors.New("owner is required for scoped affinity")
	}
	return s.reconcile(ctx, group, owner, thread, session, selectBinding)
}

func (s *Store) reconcile(ctx context.Context, group, owner, thread, session string, selectBinding func(*Binding) (Binding, error)) (Binding, error) {
	if err := ctx.Err(); err != nil {
		return Binding{}, err
	}
	groupKey := hashID("group", group)
	if owner != "" {
		groupKey = hashID("owner", groupKey+hashID("owner", owner))
	}
	var result Binding
	err := s.withStore(func(db *state.Store) error {
		// Untyped bindings are a separate compatibility interface and must not be
		// interpreted as thread or session identities.
		legacy := make(map[string]bool)
		if owner == "" {
			for _, id := range []string{thread, session} {
				if id == "" {
					continue
				}
				raw, err := db.Get(ctx, "affinity-binding", hashID(group, id))
				if err != nil {
					return err
				}
				legacy[id] = raw != nil
			}
		}
		return db.Update(ctx, "affinity-group", groupKey, func(raw []byte) ([]byte, error) {
			doc := groupBindings{Threads: map[string]Binding{}, Sessions: map[string]sessionBinding{}}
			if raw != nil && (json.Unmarshal(raw, &doc) != nil || doc.Threads == nil || doc.Sessions == nil) {
				return nil, errors.New("invalid affinity group")
			}
			binding, changed, err := reconcileBinding(ctx, &doc, thread, session, legacy, selectBinding)
			if err != nil {
				return nil, err
			}
			result = binding
			if !changed {
				return raw, nil
			}
			return json.Marshal(doc)
		})
	})
	return result, err
}

func reconcileBinding(ctx context.Context, doc *groupBindings, thread, session string, legacy map[string]bool, selectBinding func(*Binding) (Binding, error)) (Binding, bool, error) {
	tk, sk := "", ""
	if thread != "" {
		tk = hashID("thread", thread)
	}
	if session != "" {
		sk = hashID("session", session)
	}
	tb, hasThread := doc.Threads[tk]
	sb, hasSession := doc.Sessions[sk]
	if (!hasThread && legacy[thread]) || (!hasSession && legacy[session]) {
		return Binding{}, false, ErrConflict
	}
	var existing *Binding
	if thread != "" {
		if hasThread {
			existing = &tb
		}
		if session != "" && hasSession && sb.Standalone != nil {
			if existing != nil && *existing != *sb.Standalone {
				return Binding{}, false, ErrConflict
			}
			if existing == nil {
				b := *sb.Standalone
				existing = &b
			}
		}
	} else if session != "" && hasSession {
		if sb.Standalone != nil {
			b := *sb.Standalone
			existing = &b
		} else if len(sb.Threads) > 1 {
			return Binding{}, false, ErrConflict
		} else if len(sb.Threads) == 1 {
			b, ok := doc.Threads[sb.Threads[0]]
			if !ok {
				return Binding{}, false, errors.New("invalid affinity session")
			}
			existing = &b
		}
	}
	if err := ctx.Err(); err != nil {
		return Binding{}, false, err
	}
	b, err := selectBinding(existing)
	if err != nil {
		return Binding{}, false, err
	}
	if b.Subscription == "" || b.Account == "" {
		return Binding{}, false, errors.New("invalid affinity binding")
	}
	if existing != nil && b != *existing {
		return Binding{}, false, ErrConflict
	}
	changed := false
	if thread != "" {
		if !hasThread {
			doc.Threads[tk] = b
			changed = true
		}
		if session != "" {
			if sb.Standalone != nil {
				sb.Standalone = nil
				changed = true
			}
			found := false
			for _, v := range sb.Threads {
				if v == tk {
					found = true
					break
				}
			}
			if !found {
				sb.Threads = append(sb.Threads, tk)
				changed = true
			}
			doc.Sessions[sk] = sb
		}
	}
	if thread == "" && session != "" && !hasSession {
		sb.Standalone = &b
		doc.Sessions[sk] = sb
		changed = true
	}
	return b, changed, nil
}

// ReconcileKey resolves a per-key binding, allowing the caller to replace it.
func (s *Store) ReconcileKey(ctx context.Context, group, key string, choose func(*Binding) (Binding, error)) (Binding, error) {
	b, _, err := s.ReconcileKeyState(ctx, group, key, func(b *Binding, _ bool) (Binding, error) { return choose(b) })
	return b, err
}

// ReconcileKeyState atomically resolves a binding and its pending reassignment.
func (s *Store) ReconcileKeyState(ctx context.Context, group, key string, choose func(*Binding, bool) (Binding, error)) (Binding, uint64, error) {
	var result Binding
	var generation uint64
	err := s.updateKey(ctx, group, key, func(old keyBinding, found bool) (keyBinding, error) {
		generation = old.Generation
		var existing *Binding
		if found {
			b := old.Binding
			existing = &b
		}
		b, err := choose(existing, old.Pending)
		if err != nil {
			return old, err
		}
		if b.Subscription == "" || b.Account == "" {
			return old, errors.New("invalid affinity binding")
		}
		result = b
		generation = old.Generation
		if !found || b != old.Binding || old.Pending || generation == 0 {
			generation++
		}
		return keyBinding{Binding: b, Generation: generation}, nil
	})
	return result, generation, err
}

// RejectKey marks only the assignment that actually produced the rejection.
func (s *Store) RejectKey(ctx context.Context, group, key string, expected Binding, generation uint64) error {
	return s.updateKey(ctx, group, key, func(old keyBinding, found bool) (keyBinding, error) {
		if found && old.Binding == expected && old.Generation == generation {
			old.Pending = true
		}
		return old, nil
	})
}
func (s *Store) updateKey(ctx context.Context, group, key string, update func(keyBinding, bool) (keyBinding, error)) error {
	if key == "" {
		return errors.New("key is required")
	}
	id := hashID("key", hashID("group", group)+hashID("key", key))
	return s.withStore(func(db *state.Store) error {
		return db.Update(ctx, "affinity-key", id, func(raw []byte) ([]byte, error) {
			var old keyBinding
			found := raw != nil
			if found && json.Unmarshal(raw, &old) != nil {
				return nil, errors.New("invalid affinity key")
			}
			next, err := update(old, found)
			if err != nil || next == old {
				return raw, err
			}
			return json.Marshal(next)
		})
	})
}

// QuotaRejection persists an upstream exhaustion independently of key bindings.
type QuotaRejection struct {
	Until    time.Time `json:"until"`
	Unknown  bool      `json:"unknown,omitempty"`
	Observed time.Time `json:"observed"`
}

func (s *Store) Quota(ctx context.Context, name string, update func(*QuotaRejection) (*QuotaRejection, error)) (*QuotaRejection, error) {
	var result *QuotaRejection
	err := s.withStore(func(db *state.Store) error {
		return db.Update(ctx, "affinity-quota", hashID("quota", name), func(raw []byte) ([]byte, error) {
			var old *QuotaRejection
			if raw != nil && (json.Unmarshal(raw, &old) != nil || old == nil) {
				return nil, errors.New("invalid quota rejection")
			}
			next, err := update(old)
			if err != nil {
				return nil, err
			}
			result = next
			if next == nil {
				return nil, nil
			}
			if old != nil && *next == *old {
				return raw, nil
			}
			return json.Marshal(next)
		})
	})
	return result, err
}

// ReadQuota observes the last shared rejection without taking a write lock.
func (s *Store) ReadQuota(ctx context.Context, name string) (*QuotaRejection, error) {
	var old *QuotaRejection
	err := s.withStore(func(db *state.Store) error {
		raw, err := db.Get(ctx, "affinity-quota", hashID("quota", name))
		if err != nil || raw == nil {
			return err
		}
		if json.Unmarshal(raw, &old) != nil || old == nil {
			return errors.New("invalid quota rejection")
		}
		return nil
	})
	return old, err
}
