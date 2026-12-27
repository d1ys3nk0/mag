package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"io"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

func keys(configPath string, args []string, out io.Writer) error {
	invalid := errors.New("invalid arguments for keys, see mag keys --help")
	if len(args) == 0 {
		return invalid
	}
	command, args := args[0], args[1:]
	switch command {
	case "create":
		return createKey(configPath, args, out)
	case "list":
		if len(args) != 0 {
			return invalid
		}
	case "revoke", "rotate":
		if len(args) != 1 || args[0] == "" {
			return invalid
		}
	default:
		return invalid
	}

	root, err := subscription.StateRoot()
	if err != nil {
		return err
	}
	registry := clientkey.Open(root)
	switch command {
	case "revoke":
		return registry.RevokeManaged(args[0])
	case "rotate":
		key, secret, err := registry.Replace(args[0])
		return writeIssuedKey(out, key, secret, err)
	}
	keys, handled, err := registry.ListLive()
	if !handled {
		keys, err = registry.List()
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(keys)
}

func createKey(configPath string, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("keys create", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	name := flags.String("name", "", "")
	service := flags.Bool("service", false, "")
	legacyGroup := flags.String("legacy-group", "", "")
	var groups []string
	flags.Func("group", "", func(group string) error {
		groups = append(groups, group)
		return nil
	})
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || len(groups) == 0 {
		return errors.New("keys create requires --name NAME and one or more --group GROUP")
	}
	if *legacyGroup != "" && (!*service || len(groups) != 1) {
		return errors.New("legacy group requires a service key with exactly one group scope")
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	for _, group := range groups {
		if _, ok := cfg.Groups[group]; !ok {
			return errors.New("key scope is not a configured group")
		}
	}
	root, err := subscription.StateRoot()
	if err != nil {
		return err
	}
	registry := clientkey.Open(root)
	if *service {
		key, secret, err := registry.CreateService(*name, groups, *legacyGroup)
		return writeIssuedKey(out, key, secret, err)
	}
	key, secret, err := registry.Create(*name, groups)
	return writeIssuedKey(out, key, secret, err)
}

func writeIssuedKey(out io.Writer, key clientkey.Key, secret string, err error) error {
	if err != nil {
		return err
	}
	if err := json.NewEncoder(out).Encode(struct {
		clientkey.Key
		Secret string `json:"secret"`
	}{key, secret}); err != nil {
		return errors.New("key was saved but its output could not be written; list and revoke it before retrying")
	}
	return nil
}
