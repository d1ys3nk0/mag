package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

func identityRegistry() (clientkey.Registry, error) {
	root, err := subscription.StateRoot()
	if err != nil {
		return clientkey.Registry{}, err
	}
	return clientkey.Open(root), nil
}

func users(ctx context.Context, configPath string, args []string, out io.Writer) error {
	invalid := errors.New("invalid arguments for users, see mag users --help")
	if len(args) == 0 {
		return invalid
	}
	command, args := args[0], args[1:]
	registry, err := identityRegistry()
	if err != nil {
		return err
	}
	switch command {
	case "list":
		if len(args) != 0 {
			return invalid
		}
		list, err := registry.Users()
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(list)
	case "delete":
		if len(args) != 1 {
			return invalid
		}
		return registry.DeleteUser(args[0])
	case "info":
		return identityInfo(ctx, configPath, registry, args, true, out)
	case "create", "update":
		target := ""
		if command == "update" {
			if len(args) == 0 || args[0] == "" {
				return invalid
			}
			target, args = args[0], args[1:]
		}
		flags := identityFlags("users " + command)
		name := flags.String("name", "", "")
		patch := registerPermissionFlags(flags)
		if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
			return invalid
		}
		if command == "update" {
			return registry.UpdateUser(target, *name, patch.apply)
		}
		if *name == "" {
			return errors.New("users create requires --name NAME")
		}
		var permissions clientkey.Permissions
		patch.apply(&permissions)
		user, err := registry.CreateUser(*name, permissions)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(user)
	default:
		return invalid
	}
}

func identityFlags(name string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	return flags
}

type permissionPatch struct {
	groups   *clientkey.Filter
	models   *clientkey.Filter
	services *clientkey.Filter
}

func registerPermissionFlags(flags *flag.FlagSet) *permissionPatch {
	patch := &permissionPatch{}
	for dimension, target := range map[string]**clientkey.Filter{
		"groups": &patch.groups, "models": &patch.models, "services": &patch.services,
	} {
		for _, kind := range []string{"only", "deny"} {
			flags.Func(dimension+"-"+kind, "", func(value string) error {
				if *target != nil {
					return fmt.Errorf("provide one filter for %s", dimension)
				}
				filter := &clientkey.Filter{}
				// An explicit empty value clears that dimension.
				if value != "" {
					values := strings.Split(value, ",")
					for i := range values {
						values[i] = strings.TrimSpace(values[i])
					}
					if kind == "only" {
						filter.Only = values
					} else {
						filter.Deny = values
					}
				}
				*target = filter
				return nil
			})
		}
	}
	return patch
}

func (p permissionPatch) apply(permissions *clientkey.Permissions) {
	if p.groups != nil {
		permissions.Groups = *p.groups
	}
	if p.models != nil {
		permissions.Models = *p.models
	}
	if p.services != nil {
		permissions.Services = *p.services
	}
}
