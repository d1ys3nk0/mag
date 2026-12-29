// Package affinity persists conversation bindings without storing identifiers in filenames.
package affinity

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"time"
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
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return Binding{}, err
	}
	groupKey := hashID("group", group)
	if owner != "" {
		groupKey = hashID("owner", groupKey+hashID("owner", owner))
	}
	lock, err := os.OpenFile(filepath.Join(s.dir, "group-"+groupKey+".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return Binding{}, err
	}
	defer lock.Close()
	if err = lockGroup(ctx, int(lock.Fd())); err != nil {
		return Binding{}, err
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	path := filepath.Join(s.dir, "group-"+groupKey+".json")
	doc := groupBindings{Threads: map[string]Binding{}, Sessions: map[string]sessionBinding{}}
	raw, err := os.ReadFile(path)
	if err == nil {
		if err = json.Unmarshal(raw, &doc); err != nil || doc.Threads == nil || doc.Sessions == nil {
			return Binding{}, errors.New("invalid affinity group")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return Binding{}, err
	}
	tk, sk := "", ""
	if thread != "" {
		tk = hashID("thread", thread)
	}
	if session != "" {
		sk = hashID("session", session)
	}
	tb, hasThread := doc.Threads[tk]
	sb, hasSession := doc.Sessions[sk]
	// The old format did not record the identifier type, so it cannot be migrated safely.
	for _, item := range []struct {
		id    string
		known bool
	}{{thread, hasThread}, {session, hasSession}} {
		if owner == "" && item.id != "" && !item.known {
			if _, found, err := s.Get(group, item.id); err != nil {
				return Binding{}, err
			} else if found {
				return Binding{}, ErrConflict
			}
		}
	}
	var existing *Binding
	if thread != "" {
		if hasThread {
			existing = &tb
		}
		if session != "" && hasSession && sb.Standalone != nil {
			if existing != nil && *existing != *sb.Standalone {
				return Binding{}, ErrConflict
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
			return Binding{}, ErrConflict
		} else if len(sb.Threads) == 1 {
			b, ok := doc.Threads[sb.Threads[0]]
			if !ok {
				return Binding{}, errors.New("invalid affinity session")
			}
			existing = &b
		}
	}
	if err := ctx.Err(); err != nil {
		return Binding{}, err
	}
	b, err := selectBinding(existing)
	if err != nil {
		return Binding{}, err
	}
	if b.Subscription == "" || b.Account == "" {
		return Binding{}, errors.New("invalid affinity binding")
	}
	if existing != nil && b != *existing {
		return Binding{}, ErrConflict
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
	if changed {
		if err := writeGroup(s.dir, path, doc); err != nil {
			return Binding{}, err
		}
	}
	return b, nil
}
func writeGroup(dir, path string, doc groupBindings) error { return writeJSON(dir, path, doc) }
func writeJSON(dir, path string, doc any) error {
	data, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".group-*")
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
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func lockGroup(ctx context.Context, fd int) error {
	if ctx.Done() == nil {
		return syscall.Flock(fd, syscall.LOCK_EX)
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EINTR) {
			return err
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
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
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return err
	}
	groupKey := hashID("group", group)
	lock, err := os.OpenFile(filepath.Join(s.dir, "group-"+groupKey+".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := lockGroup(ctx, int(lock.Fd())); err != nil {
		return err
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	path := filepath.Join(s.dir, "group-"+groupKey+".json")
	doc := groupBindings{Threads: map[string]Binding{}, Sessions: map[string]sessionBinding{}, Keys: map[string]keyBinding{}}
	raw, err := os.ReadFile(path)
	if err == nil {
		if json.Unmarshal(raw, &doc) != nil || doc.Threads == nil || doc.Sessions == nil {
			return errors.New("invalid affinity group")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if doc.Keys == nil {
		doc.Keys = map[string]keyBinding{}
	}
	id := hashID("key", key)
	old, found := doc.Keys[id]
	next, err := update(old, found)
	if err != nil {
		return err
	}
	if next != old {
		doc.Keys[id] = next
		return writeGroup(s.dir, path, doc)
	}
	return nil
}

// QuotaRejection persists an upstream exhaustion independently of key bindings.
type QuotaRejection struct {
	Until    time.Time `json:"until"`
	Unknown  bool      `json:"unknown,omitempty"`
	Observed time.Time `json:"observed"`
}

func (s *Store) Quota(ctx context.Context, name string, update func(*QuotaRejection) (*QuotaRejection, error)) (*QuotaRejection, error) {
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return nil, err
	}
	id := hashID("quota", name)
	lock, err := os.OpenFile(filepath.Join(s.dir, "quota-"+id+".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	if err := lockGroup(ctx, int(lock.Fd())); err != nil {
		return nil, err
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	path := filepath.Join(s.dir, "quota-"+id+".json")
	var old *QuotaRejection
	raw, err := os.ReadFile(path)
	if err == nil {
		var value QuotaRejection
		if json.Unmarshal(raw, &value) != nil || value.Until.IsZero() {
			return nil, errors.New("invalid quota rejection")
		}
		old = &value
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	next, err := update(old)
	if err != nil {
		return nil, err
	}
	if next == nil {
		if old != nil {
			if err := os.Remove(path); err != nil {
				return nil, err
			}
			d, err := os.Open(s.dir)
			if err != nil {
				return nil, err
			}
			defer d.Close()
			if err := d.Sync(); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}
	if old == nil || *next != *old {
		if err := writeJSON(s.dir, path, next); err != nil {
			return nil, err
		}
	}
	return next, nil
}
