package affinity

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

// ConversationCounts returns current thread and standalone-session assignments.
// Session aliases and per-key pins are excluded. Group files are atomically
// replaced by writers, so each file is read as a complete snapshot.
func (s *Store) ConversationCounts() (map[string]uint64, error) {
	counts := make(map[string]uint64)
	paths, err := filepath.Glob(filepath.Join(s.dir, "group-*.json"))
	if err != nil {
		return nil, err
	}
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var doc groupBindings
		if err := json.Unmarshal(raw, &doc); err != nil || doc.Threads == nil || doc.Sessions == nil {
			return nil, errors.New("invalid affinity group")
		}
		for _, b := range doc.Threads {
			counts[b.Subscription]++
		}
		for _, session := range doc.Sessions {
			if session.Standalone != nil {
				counts[session.Standalone.Subscription]++
			}
		}
	}
	return counts, nil
}
