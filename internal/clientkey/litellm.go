package clientkey

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
	"unicode"
)

// LiteLLMExport is an operator-prepared snapshot of one LiteLLM instance.
// User IDs must come from verified ownership records on that instance.
type LiteLLMExport struct {
	Instance      string            `json:"instance"`
	OwnerMappings map[string]string `json:"owner_mappings,omitempty"`
	Keys          []LiteLLMKey      `json:"keys"`
}

type LiteLLMKey struct {
	SHA256         string     `json:"sha256"`
	VerifiedUserID string     `json:"verified_user_id,omitempty"`
	ExpiresAt      *time.Time `json:"expires_at,omitempty"`
	Blocked        bool       `json:"blocked,omitempty"`
	Revoked        bool       `json:"revoked,omitempty"`
}

// ImportLiteLLM publishes one atomic offline import. Existing digests retain
// their grants and ownership, and subsequent snapshots can only restrict them.
func (r Registry) ImportLiteLLM(input LiteLLMExport, grant Grant) (int, error) {
	if !validSourceID(input.Instance) || len(input.Keys) == 0 ||
		!validKey(grant.key("LiteLLM key", "imported-owner").withID("imported-key")) {
		return 0, errors.New("import requires an instance, keys and valid MAG grant scopes")
	}
	if !r.postgres() {
		if err := os.MkdirAll(r.root, 0700); err != nil {
			return 0, err
		}
		lock, err := r.acquireControlLock()
		if err != nil {
			return 0, fmt.Errorf("LiteLLM import requires exclusive access to MAG state: %w", err)
		}
		defer lock.Close()
	}
	inserted := 0
	err := r.update(func(records []record) ([]record, error) {
		hashes := make(map[string]int, len(records))
		owners := make(map[string]string)
		for index, existing := range records {
			hashes[existing.Hash] = index
			if existing.LiteLLMInstance == input.Instance && existing.VerifiedUserID != "" {
				owners[existing.VerifiedUserID] = existing.OwnerID
			}
		}
		for user, owner := range input.OwnerMappings {
			if !validSourceID(user) || !personalOwner(records, owner) || (owners[user] != "" && owners[user] != owner) {
				return nil, errors.New("owner mapping must name a verified user and an existing personal owner without changing established ownership")
			}
			owners[user] = owner
		}
		for index, key := range input.Keys {
			digest, err := hex.DecodeString(key.SHA256)
			if err != nil || len(digest) != sha256.Size || (key.VerifiedUserID != "" && !validSourceID(key.VerifiedUserID)) {
				return nil, fmt.Errorf("invalid digest or verified user ID for import row %d", index+1)
			}
			hash := hex.EncodeToString(digest)
			if position, ok := hashes[hash]; ok {
				existing := &records[position]
				if existing.LiteLLMInstance != input.Instance || existing.VerifiedUserID != key.VerifiedUserID {
					return nil, fmt.Errorf("credential source or ownership conflicts for import row %d", index+1)
				}
				existing.Revoked = existing.Revoked || key.Revoked
				existing.Blocked = existing.Blocked || key.Blocked
				if key.ExpiresAt != nil && (existing.ExpiresAt == nil || key.ExpiresAt.Before(*existing.ExpiresAt)) {
					existing.ExpiresAt = key.ExpiresAt
				}
				continue
			}
			owner := owners[key.VerifiedUserID]
			if owner == "" {
				owner = rand.Text()
				if key.VerifiedUserID != "" {
					owners[key.VerifiedUserID] = owner
				}
			}
			hashes[hash] = len(records)
			records = append(records, record{
				Key: grant.key("LiteLLM key", owner).withID(rand.Text()), Hash: hash,
				LiteLLMInstance: input.Instance, VerifiedUserID: key.VerifiedUserID,
				ExpiresAt: key.ExpiresAt, Blocked: key.Blocked, Revoked: key.Revoked,
			})
			inserted++
		}
		return records, nil
	})
	if err != nil {
		return 0, err
	}
	return inserted, nil
}

func (k Key) withID(id string) Key {
	k.ID = id
	return k
}

func validSourceID(id string) bool {
	return id != "" && strings.TrimSpace(id) == id && !strings.ContainsFunc(id, unicode.IsControl)
}
