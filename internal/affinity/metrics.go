package affinity

import (
	"encoding/json"
	"errors"

	"github.com/d1ys3nk0/mag/internal/state"
)

// ConversationCounts returns current thread and standalone-session assignments.
func (s *Store) ConversationCounts() (map[string]uint64, error) {
	counts := make(map[string]uint64)
	err := s.withStore(func(db *state.Store) error {
		rows, err := db.DB.Query(`SELECT data FROM mag_state WHERE namespace='affinity-group'`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var raw []byte
			if err := rows.Scan(&raw); err != nil {
				return err
			}
			var doc groupBindings
			if err := json.Unmarshal(raw, &doc); err != nil || doc.Threads == nil || doc.Sessions == nil {
				return errors.New("invalid affinity group")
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
		return rows.Err()
	})
	return counts, err
}
