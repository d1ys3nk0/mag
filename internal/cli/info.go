package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/policy"
)

type inspectedKey struct {
	clientkey.Key
	Status     string     `json:"status"`
	UserID     string     `json:"user_id"`
	LastActive *time.Time `json:"last_active"`
}

type identityReport struct {
	User             clientkey.User              `json:"user"`
	UserStatus       string                      `json:"user_status"`
	Key              *inspectedKey               `json:"key,omitempty"`
	Keys             *[]inspectedKey             `json:"keys,omitempty"`
	LastActive       *time.Time                  `json:"last_active"`
	Effective        *clientkey.Permissions      `json:"effective_permissions,omitempty"`
	EffectiveByGroup map[string]groupPermissions `json:"effective_permissions_by_group,omitempty"`
	Usage            UsageReport                 `json:"usage"`
}

func identityInfo(ctx context.Context, configPath string, registry clientkey.Registry, args []string, isUser bool, out io.Writer) error {
	if len(args) == 0 || args[0] == "" {
		return errors.New("info requires a username or key ID")
	}
	flags := identityFlags("info")
	period := flags.String("period", "monthly", "")
	asJSON := flags.Bool("json", false, "")
	if err := flags.Parse(args[1:]); err != nil || flags.NArg() != 0 {
		return errors.New("info accepts an identity, --period PERIOD and --json")
	}

	var user clientkey.User
	var key clientkey.Key
	var err error
	if isUser {
		user, err = registry.User(args[0])
	} else {
		key, err = registry.Key(args[0])
		if err == nil {
			user, err = registry.UserByID(key.UserID())
		}
	}
	if err != nil {
		return err
	}
	usage, err := inspectUsage(ctx, configPath, user.ID, key.ID, key.BudgetID(), *period)
	if err != nil {
		return err
	}
	result := identityReport{User: user, UserStatus: "active", LastActive: usage.LastActive, Usage: usage}
	if user.DeletedAt != nil {
		result.UserStatus = "deleted"
	}
	now := time.Now()
	if isUser {
		keys, err := registry.UserKeys(user.ID)
		if err != nil {
			return err
		}
		inspected := make([]inspectedKey, 0, len(keys))
		for _, k := range keys {
			row := inspectedKey{Key: k, Status: k.Status(now), UserID: k.UserID()}
			if at, ok := usage.KeyLastActive[k.ID]; ok {
				row.LastActive = &at
			}
			inspected = append(inspected, row)
		}
		result.Keys = &inspected
	} else {
		result.Key = &inspectedKey{Key: key, Status: key.Status(now), UserID: user.ID, LastActive: usage.LastActive}
		p := key.EffectivePermissions()
		result.Effective = &p
		cfg, err := config.Load(configPath)
		if err == nil {
			result.EffectiveByGroup = effectiveGroups(p, cfg)
		} else if configPath != "./config.yaml" || os.Getenv("MAG_CONFIG") != "" || !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if *asJSON {
		return json.NewEncoder(out).Encode(result)
	}
	return writeIdentityInfo(out, result)
}

type groupPermissions struct {
	clientkey.Permissions
	GatewayModels *policy.ModelPolicy `json:"gateway_models,omitempty"`
}

func effectiveGroups(p clientkey.Permissions, cfg *config.Config) map[string]groupPermissions {
	result := make(map[string]groupPermissions)
	for name, group := range cfg.Groups {
		if !p.Groups.Allows(name) {
			continue
		}
		models, gateway := effectiveModels(p.Models, group.Models)
		services := make([]string, 0, len(group.Services))
		for service := range group.Services {
			services = append(services, service)
		}
		slices.Sort(services)
		result[name] = groupPermissions{clientkey.Permissions{
			Groups: clientkey.Filter{Only: []string{name}}, Models: models,
			Services: p.Services.Intersect(clientkey.Filter{Only: services}),
		}, gateway}
	}
	return result
}

// Keep gateway patterns visible when the intersection cannot be represented
// by a finite list of exact identifiers.
func effectiveModels(models clientkey.Filter, gateway *policy.ModelPolicy) (clientkey.Filter, *policy.ModelPolicy) {
	if gateway == nil {
		return models, nil
	}
	if models.Only != nil {
		return clientkey.Filter{Only: slices.DeleteFunc(slices.Clone(models.Only), func(model string) bool {
			return !gateway.Allows(model)
		})}, nil
	}
	var rule clientkey.Filter
	for _, pattern := range gateway.Only {
		if pattern.Regex != "" {
			return models, gateway
		}
		rule.Only = append(rule.Only, pattern.Literal)
	}
	for _, pattern := range gateway.Deny {
		if pattern.Regex != "" {
			return models, gateway
		}
		rule.Deny = append(rule.Deny, pattern.Literal)
	}
	return models.Intersect(rule), nil
}

func writeIdentityInfo(out io.Writer, report identityReport) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintf(w, "User\t%s\nUser ID\t%s\nUser status\t%s\nUser created\t%s\n", report.User.Name,
		report.User.ID, report.UserStatus, displayTime(report.User.CreatedAt))
	if report.User.DeletedAt != nil {
		fmt.Fprintln(w, "User deleted\t"+displayTime(report.User.DeletedAt))
	}
	if report.Key != nil {
		k := report.Key
		fmt.Fprintf(w, "Key\t%s\nKey ID\t%s\nKey status\t%s\nIssued\t%s\nExpires\t%s\nRevoked\t%s\nBudget ID\t%s\n",
			k.Name, k.ID, k.Status, displayTime(k.CreatedAt), displayTime(k.ExpiresAt), displayTime(k.RevokedAt), k.BudgetID())
		if k.RotatedFrom != "" {
			fmt.Fprintln(w, "Rotated from\t"+k.RotatedFrom)
		}
	}
	fmt.Fprintln(w, "Last active\t"+displayTime(report.LastActive))
	printPermissions(w, "User permissions", report.User.Permissions)
	if report.Key != nil {
		printPermissions(w, "Key permissions", report.Key.Permissions())
		printPermissions(w, "Effective permissions", *report.Effective)
		groups := make([]string, 0, len(report.EffectiveByGroup))
		for group := range report.EffectiveByGroup {
			groups = append(groups, group)
		}
		slices.Sort(groups)
		for _, group := range groups {
			entry := report.EffectiveByGroup[group]
			printPermissions(w, "Effective permissions in "+group, entry.Permissions)
			if entry.GatewayModels != nil {
				data, _ := json.Marshal(entry.GatewayModels)
				fmt.Fprintln(w, "  Gateway model rule	"+string(data))
			}
		}
	}
	if report.Keys != nil {
		fmt.Fprintln(w, "\nAPI keys\nID\tName\tStatus\tLast active")
		for _, k := range *report.Keys {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", k.ID, k.Name, k.Status, displayTime(k.LastActive))
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return writeUsage(out, report.Usage)
}

func printPermissions(w io.Writer, title string, p clientkey.Permissions) {
	fmt.Fprintf(w, "\n%s\n  Groups\t%s\n  Models\t%s\n  Services\t%s\n",
		title, displayFilter(p.Groups), displayFilter(p.Models), displayFilter(p.Services))
}

func displayFilter(f clientkey.Filter) string {
	switch {
	case len(f.Only) > 0:
		return strings.Join(f.Only, ", ")
	case f.Only != nil:
		return "none"
	case len(f.Deny) > 0:
		return "all except " + strings.Join(f.Deny, ", ")
	default:
		return "all"
	}
}

func displayTime(t *time.Time) string {
	if t == nil {
		return "unknown"
	}
	return t.UTC().Format("2006-01-02 15:04:05 UTC")
}
