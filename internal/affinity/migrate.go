package affinity

import (
	"encoding/json"
	"errors"
	"strings"
)

// RenameSubscription rewrites only the subscription values. Filenames,
// identifier hashes and account IDs must survive the round trip unchanged.
func RenameSubscription(name string, data []byte, from, to string) ([]byte, error) {
	changed := false
	rename := func(b *Binding) error {
		switch b.Subscription {
		case "":
			return errors.New("invalid affinity binding")
		case to:
			return errors.New("destination subscription alias is already used by an affinity binding")
		case from:
			b.Subscription = to
			changed = true
		}
		if b.Account == "" {
			return errors.New("invalid affinity account")
		}
		return nil
	}
	var record any
	if strings.HasPrefix(name, "group-") {
		var group groupBindings
		if err := json.Unmarshal(data, &group); err != nil || group.Threads == nil || group.Sessions == nil {
			return nil, errors.New("invalid affinity group")
		}
		for id, binding := range group.Threads {
			if err := rename(&binding); err != nil {
				return nil, err
			}
			group.Threads[id] = binding
		}
		for _, session := range group.Sessions {
			if session.Standalone != nil {
				if err := rename(session.Standalone); err != nil {
					return nil, err
				}
			}
		}
		record = group
	} else {
		var binding Binding
		if err := json.Unmarshal(data, &binding); err != nil {
			return nil, errors.New("invalid legacy affinity binding")
		}
		if err := rename(&binding); err != nil {
			return nil, err
		}
		record = binding
	}
	if !changed {
		return data, nil
	}
	return json.Marshal(record)
}
