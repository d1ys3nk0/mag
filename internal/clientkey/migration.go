package clientkey

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/d1ys3nk0/mag/internal/state"
)

type registryData struct {
	Version int      `json:"version"`
	Users   []User   `json:"users"`
	Keys    []record `json:"keys"`
}

const registryVersion = 1

var errInvalidRegistry = errors.New("invalid key registry")

// Migrate atomically upgrades a legacy grants array. Older binaries reject the
// envelope rather than continuing to authorize grants without user policies.
func (r Registry) Migrate(ctx context.Context) error {
	store, closeStore, err := r.openStore()
	if err != nil {
		return err
	}
	defer closeStore()
	raw, err := store.Get(ctx, registryNamespace, registryKey)
	if err != nil {
		return err
	}
	if registryFormat(raw) == '{' {
		_, err := decodeRegistry(raw)
		return err
	}
	return upgradeRegistry(ctx, store)
}

func registryFormat(raw []byte) byte {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return 0
	}
	return raw[0]
}

func (r Registry) load(ctx context.Context) (registryData, error) {
	store, closeStore, err := r.openStore()
	if err != nil {
		return registryData{}, err
	}
	defer closeStore()
	raw, err := store.Get(ctx, registryNamespace, registryKey)
	if err != nil {
		return registryData{}, err
	}
	if registryFormat(raw) == '[' {
		if err := upgradeRegistry(ctx, store); err != nil {
			return registryData{}, err
		}
		raw, err = store.Get(ctx, registryNamespace, registryKey)
		if err != nil {
			return registryData{}, err
		}
	}
	return decodeRegistry(raw)
}

func decodeRegistry(raw []byte) (registryData, error) {
	data := registryData{Version: registryVersion, Users: []User{}, Keys: []record{}}
	if raw == nil {
		return data, nil
	}
	format := registryFormat(raw)
	if format != '[' && format != '{' {
		return registryData{}, errInvalidRegistry
	}
	legacy := format == '['
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	target := any(&data)
	if legacy {
		target = &data.Keys
	}
	if err := dec.Decode(target); err != nil || data.Version != registryVersion || data.Keys == nil || data.Users == nil {
		return registryData{}, errInvalidRegistry
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return registryData{}, errInvalidRegistry
	}
	keyIDs := make(map[string]bool, len(data.Keys))
	hashes := make(map[string]bool, len(data.Keys))
	for i := range data.Keys {
		rec := &data.Keys[i]
		digest, err := hex.DecodeString(rec.Hash)
		rec.Hash = strings.ToLower(rec.Hash)
		if !validKey(rec.Key) || keyIDs[rec.ID] || hashes[rec.Hash] || err != nil || len(digest) != sha256.Size {
			return registryData{}, errInvalidRegistry
		}
		if legacy && (len(rec.Groups) == 0 || rec.Budget != "" || rec.RotatedFrom != "" ||
			len(rec.GroupsDeny)+len(rec.ModelsDeny)+len(rec.ServicesDeny) > 0) {
			return registryData{}, errInvalidRegistry
		}
		keyIDs[rec.ID] = true
		hashes[rec.Hash] = true
	}
	if legacy {
		data.migrateUsers(time.Now())
	}
	users := make(map[string]bool, len(data.Users))
	usernames := make(map[string]bool, len(data.Users))
	deleted := make(map[string]bool)
	for _, user := range data.Users {
		if user.ID == "" || !validName(user.Name) || usernames[user.Name] || users[user.ID] || !user.Permissions.valid() {
			return registryData{}, errInvalidRegistry
		}
		users[user.ID] = true
		usernames[user.Name] = true
		deleted[user.ID] = user.DeletedAt != nil
	}
	for _, rec := range data.Keys {
		if !users[rec.UserID()] || (deleted[rec.UserID()] && !rec.Revoked) || !keyIDs[rec.BudgetID()] ||
			(rec.RotatedFrom != "" && !keyIDs[rec.RotatedFrom]) {
			return registryData{}, errInvalidRegistry
		}
	}
	return data, nil
}

func (d *registryData) migrateUsers(now time.Time) {
	noAccess := Filter{Only: []string{}}
	owners := make(map[string]int)
	for i := range d.Keys {
		rec := &d.Keys[i]
		rec.Budget = rec.ID
		id := rec.UserID()
		index, exists := owners[id]
		if !exists {
			index = len(d.Users)
			owners[id] = index
			d.Users = append(d.Users, User{
				ID: id, Name: d.uniqueName(strings.TrimSpace(rec.Name)),
				Permissions: Permissions{noAccess, noAccess, noAccess},
			})
		}
		if rec.Status(now) == "active" {
			user := &d.Users[index]
			user.Permissions = user.Permissions.legacyUnion(rec.Permissions())
		}
	}
}

func (d *registryData) uniqueName(base string) string {
	name := base
	for n := 2; slices.ContainsFunc(d.Users, func(u User) bool { return u.Name == name }); n++ {
		name = fmt.Sprintf("%s-%d", base, n)
	}
	return name
}

func (d *registryData) key(id string) (*record, error) {
	for i := range d.Keys {
		if d.Keys[i].ID == id {
			return &d.Keys[i], nil
		}
	}
	return nil, errors.New("no key with that ID")
}

func (d *registryData) effectiveKey(rec record) Key {
	key := rec.Key
	if user, err := d.userByID(key.UserID()); err == nil {
		key.userPermissions = &user.Permissions
	}
	return key
}

func upgradeRegistry(ctx context.Context, store *state.Store) error {
	return store.Update(ctx, registryNamespace, registryKey, func(raw []byte) ([]byte, error) {
		data, err := decodeRegistry(raw)
		if err != nil {
			return nil, err
		}
		return json.Marshal(data)
	})
}
