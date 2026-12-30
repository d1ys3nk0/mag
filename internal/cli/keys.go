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
	case "import-litellm":
		return importLiteLLM(configPath, args, out)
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
	owner := flags.String("owner", "", "")
	service := flags.Bool("service", false, "")
	legacyGroup := flags.String("legacy-group", "", "")
	grant := registerKeyGrantFlags(flags)
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || len(grant.Groups) == 0 {
		return errors.New("keys create requires --name NAME and one or more --group GROUP")
	}
	if *legacyGroup != "" && (!*service || len(grant.Groups) != 1) {
		return errors.New("legacy group requires a service key with exactly one group scope")
	}
	if *owner != "" && *service {
		return errors.New("keys create --owner accepts personal owners; use rotate for a service key")
	}
	registry, err := keyRegistry(configPath, grant)
	if err != nil {
		return err
	}
	if *owner != "" {
		key, secret, err := registry.IssueOwned(*owner, *name, *grant)
		return writeIssuedKey(out, key, secret, err)
	}
	key, secret, err := registry.CreateScoped(*name, *grant, *service, *legacyGroup)
	return writeIssuedKey(out, key, secret, err)
}

func registerKeyGrantFlags(flags *flag.FlagSet) *clientkey.Grant {
	grant := &clientkey.Grant{}
	for name, values := range map[string]*[]string{
		"group": &grant.Groups, "model": &grant.Models, "allow-service": &grant.Services,
	} {
		flags.Func(name, "", func(value string) error {
			*values = append(*values, value)
			return nil
		})
	}
	return grant
}

func keyRegistry(configPath string, grant *clientkey.Grant) (clientkey.Registry, error) {
	cfg, err := config.Load(configPath)
	if err != nil {
		return clientkey.Registry{}, err
	}
	for _, group := range grant.Groups {
		if _, ok := cfg.Groups[group]; !ok {
			return clientkey.Registry{}, errors.New("key scope is not a configured group")
		}
	}
	root, err := subscription.StateRoot()
	if err != nil {
		return clientkey.Registry{}, err
	}
	return clientkey.Open(root), nil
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
