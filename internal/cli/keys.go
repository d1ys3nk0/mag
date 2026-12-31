package cli

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"

	"github.com/d1ys3nk0/mag/internal/clientkey"
)

func keys(ctx context.Context, args []string, out io.Writer) error {
	invalid := errors.New("invalid arguments for keys, see mag keys --help")
	if len(args) == 0 {
		return invalid
	}
	command, args := args[0], args[1:]
	registry, err := identityRegistry()
	if err != nil {
		return err
	}
	switch command {
	case "create":
		flags := identityFlags("keys create")
		name := flags.String("name", "", "")
		user := flags.String("user", "", "")
		service := flags.Bool("service", false, "")
		legacyGroup := flags.String("legacy-group", "", "")
		prefix := flags.String("prefix", "", "")
		patch := registerPermissionFlags(flags)
		if err := flags.Parse(args); err != nil || flags.NArg() != 0 || *name == "" || *user == "" {
			return errors.New("keys create requires --name NAME, --user USER and valid permission filters")
		}
		var permissions clientkey.Permissions
		patch.apply(&permissions)
		key, secret, err := registry.IssueUser(*user, *name, permissions, *service, *legacyGroup, *prefix)
		return writeIssuedKey(out, key, secret, err)
	case "list":
		flags := identityFlags("keys list")
		user := flags.String("user", "", "")
		if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
			return invalid
		}
		var userID string
		if *user != "" {
			owner, err := registry.User(*user)
			if err != nil {
				return err
			}
			userID = owner.ID
		}
		keys, handled, err := registry.ListLive()
		if !handled {
			keys, err = registry.List()
		}
		if err != nil {
			return err
		}
		if userID != "" {
			keys = slices.DeleteFunc(keys, func(key clientkey.Key) bool { return key.UserID() != userID })
		}
		return json.NewEncoder(out).Encode(keys)
	case "info":
		return identityInfo(ctx, registry, args, false, out)
	case "update":
		if len(args) == 0 || args[0] == "" {
			return invalid
		}
		flags := identityFlags("keys update")
		name := flags.String("name", "", "")
		patch := registerPermissionFlags(flags)
		if err := flags.Parse(args[1:]); err != nil || flags.NArg() != 0 {
			return invalid
		}
		return registry.UpdateKey(args[0], *name, patch.apply)
	case "revoke":
		if len(args) != 1 || args[0] == "" {
			return invalid
		}
		return registry.RevokeManaged(args[0])
	case "rotate":
		if len(args) == 0 || args[0] == "" {
			return invalid
		}
		flags := identityFlags("keys rotate")
		prefix := flags.String("prefix", "", "")
		if err := flags.Parse(args[1:]); err != nil || flags.NArg() != 0 {
			return invalid
		}
		key, secret, err := registry.Replace(args[0], *prefix)
		return writeIssuedKey(out, key, secret, err)
	default:
		return invalid
	}
}

func writeIssuedKey(out io.Writer, key clientkey.Key, secret string, err error) error {
	if err != nil {
		return err
	}
	if err := json.NewEncoder(out).Encode(struct {
		clientkey.Key
		UserID string `json:"user_id"`
		Secret string `json:"secret"`
	}{key, key.UserID(), secret}); err != nil {
		return errors.New("key was saved but its output could not be written; list and revoke it before retrying")
	}
	return nil
}
