// Package cli implements the mag command line.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"sort"
	"time"

	"github.com/d1ys3nk0/mag/internal/buildinfo"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/provider"
	"github.com/d1ys3nk0/mag/internal/provider/chatgpt"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

const usage = `Usage:
  mag [--config PATH] run
  mag [--config PATH] validate
  mag [--config PATH] auth NAME (--web | --device | --file PATH | --env VARIABLE)
  mag [--config PATH] logout NAME
  mag [--config PATH] status [NAME] [--json]
  mag users create --name NAME [PERMISSION FLAGS]
  mag users list
  mag users info NAME [--period PERIOD] [--json]
  mag users update NAME [--name NAME] [PERMISSION FLAGS]
  mag users delete NAME
  mag keys create --name NAME --user USER [--service [--legacy-group GROUP]] [PERMISSION FLAGS]
  mag keys list [--user USER]
  mag keys info ID [--period PERIOD] [--json]
  mag keys update ID [--name NAME] [PERMISSION FLAGS]
  mag keys rotate ID
  mag keys revoke ID
  mag limits set (--user USER | --key ID) [--model MODEL | --service SERVICE] --unit UNIT [--period PERIOD] --limit VALUE
  mag limits list [--user USER | --key ID] [--json]
  mag limits remove ID
  mag limits release JOB_ID
  mag version

Permission flags: --groups-only, --groups-deny, --models-only, --models-deny,
  --services-only, --services-deny. Use comma-separated identifiers and at
  most one flag per dimension. Use an empty value to clear a filter.
Periods: hourly, daily, weekly, monthly (default for info), lifetime.`

func Run(ctx context.Context, args []string, out, diagnostics io.Writer) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		_, err := fmt.Fprintln(out, usage)
		return err
	}
	configPath := os.Getenv("MAG_CONFIG")
	if configPath == "" {
		configPath = "./config.yaml"
	}
	if args[0] == "--config" {
		if len(args) < 2 {
			return errors.New("--config requires a path")
		}
		configPath = args[1]
		args = args[2:]
	} else if len(args) > 0 && len(args[0]) > 9 && args[0][:9] == "--config=" {
		configPath = args[0][9:]
		args = args[1:]
	}
	if len(args) == 0 {
		return errors.New("missing command, see mag --help")
	}
	cmd, args := args[0], args[1:]
	if cmd == "version" || cmd == "--version" {
		if len(args) != 0 {
			return errors.New("version takes no arguments")
		}
		_, err := fmt.Fprintln(out, buildinfo.String())
		return err
	}
	if cmd == "add" || cmd == "del" || cmd == "list" {
		return fmt.Errorf("%s was removed; define subscriptions and groups in the config file", cmd)
	}
	if cmd != "run" && cmd != "validate" && cmd != "auth" && cmd != "logout" && cmd != "status" && cmd != "keys" && cmd != "users" && cmd != "limits" {
		return errors.New("unknown command, see mag --help")
	}
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		_, err := fmt.Fprintln(out, usage)
		return err
	}
	switch cmd {
	case "keys":
		return keys(ctx, configPath, args, out)
	case "users":
		return users(ctx, configPath, args, out)
	case "limits":
		return limits(ctx, configPath, args, out)
	}
	var name string
	if (cmd == "auth" || cmd == "logout" || cmd == "status") && len(args) > 0 && args[0] != "--json" {
		name, args = args[0], args[1:]
	}
	if (cmd == "auth" || cmd == "logout") && name == "" {
		return fmt.Errorf("%s requires a subscription name", cmd)
	}
	flags := flag.NewFlagSet(cmd, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var web, device, asJSON bool
	var file, env string
	if cmd == "auth" {
		flags.BoolVar(&web, "web", false, "")
		flags.BoolVar(&device, "device", false, "")
		flags.StringVar(&file, "file", "", "")
		flags.StringVar(&env, "env", "", "")
	}
	if cmd == "status" {
		flags.BoolVar(&asJSON, "json", false, "")
	}
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
		if cmd == "run" {
			return errors.New("run no longer accepts a name or listener flags; configure groups and server in the config file")
		}
		return fmt.Errorf("invalid arguments for %s, see mag --help", cmd)
	}
	if cmd == "logout" {
		m, err := subscription.Open()
		if err != nil {
			return err
		}
		defer m.Close()
		return m.Delete(name)
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	if cmd == "validate" {
		_, err = fmt.Fprintln(out, "Configuration is valid")
		return err
	}
	m, err := subscription.Open()
	if err != nil {
		return err
	}
	if cmd == "run" {
		return runWithinDrainDeadline(func(startDrain func(time.Time)) error {
			defer m.Close()
			return runServer(ctx, m, cfg, diagnostics, startDrain)
		})
	}
	defer m.Close()
	if cmd == "auth" {
		sub, ok := cfg.Subscriptions[name]
		if !ok {
			return fmt.Errorf("subscription %q is not configured", name)
		}
		var method, source string
		count := 0
		flags.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "web":
				if !web {
					return
				}
			case "device":
				if !device {
					return
				}
			case "file":
				source = file
			case "env":
				source = env
			}
			method = f.Name
			count++
		})
		if count != 1 || ((method == "file" || method == "env") && source == "") {
			return errors.New("choose exactly one of --web, --device, --file PATH or --env VARIABLE")
		}
		s, err := m.Acquire(name, sub.Provider)
		if err != nil {
			return err
		}
		defer s.Close()
		if method == "file" || method == "env" {
			fmt.Fprintln(diagnostics, "Importing a copy. Avoid refreshing the same session in another client.")
		}
		secretNames := []string{cfg.Metrics.BearerTokenEnv}
		for _, u := range cfg.Upstreams {
			secretNames = append(secretNames, u.APIKeyEnv)
		}
		for _, group := range cfg.Groups {
			for _, service := range group.Services {
				secretNames = append(secretNames, service.APIKeyEnv)
			}
		}
		return s.Client.Login(chatgpt.WithLoginSecretNames(ctx, secretNames), method, source)
	}
	return showStatus(ctx, m, cfg, name, asJSON, out)
}

type subscriptionReport struct {
	Name     string           `json:"name"`
	Provider string           `json:"provider"`
	Ready    bool             `json:"ready"`
	Error    string           `json:"error,omitempty"`
	Usage    *provider.Status `json:"usage,omitempty"`
}
type groupReport struct {
	Name               string `json:"name"`
	Ready              bool   `json:"ready"`
	Strategy           string `json:"strategy"`
	Models             any    `json:"models"`
	Subscriptions      int    `json:"subscriptions"`
	ReadySubscriptions int    `json:"ready_subscriptions"`
	Upstreams          int    `json:"upstreams,omitempty"`
	ReadyUpstreams     int    `json:"ready_upstreams,omitempty"`
	ModelCount         int    `json:"model_count"`
}
type statusReport struct {
	Subscriptions []subscriptionReport `json:"subscriptions"`
	Groups        []groupReport        `json:"groups"`
	Upstreams     []upstreamReport     `json:"upstreams,omitempty"`
}

func showStatus(ctx context.Context, m *subscription.Manager, cfg *config.Config, name string, asJSON bool, out io.Writer) error {
	if name != "" {
		_, isSubscription := cfg.Subscriptions[name]
		_, isUpstream := cfg.Upstreams[name]
		if !isSubscription && !isUpstream {
			return fmt.Errorf("subscription or upstream %q is not configured", name)
		}
	}
	result := statusReport{Subscriptions: []subscriptionReport{}, Groups: []groupReport{}}
	ready := map[string]bool{}
	names := make([]string, 0, len(cfg.Subscriptions))
	for n := range cfg.Subscriptions {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		sub := cfg.Subscriptions[n]
		r := subscriptionReport{Name: n, Provider: sub.Provider}
		s, err := m.Acquire(n, sub.Provider)
		if err == nil {
			var usage provider.Status
			usage, err = s.Client.Status(ctx)
			_ = s.Close()
			if err == nil {
				r.Ready = true
				r.Usage = &usage
				ready[n] = true
			}
		}
		if err != nil {
			r.Error = err.Error()
		}
		if name == "" || n == name {
			result.Subscriptions = append(result.Subscriptions, r)
		}
	}
	upstreamReady := make(map[string]bool, len(cfg.Upstreams))
	upstreamNames := make([]string, 0, len(cfg.Upstreams))
	for n := range cfg.Upstreams {
		upstreamNames = append(upstreamNames, n)
	}
	sort.Strings(upstreamNames)
	for _, n := range upstreamNames {
		report := upstreamStatus(ctx, n, cfg.Upstreams[n])
		upstreamReady[n] = report.Ready
		if name == "" || n == name {
			result.Upstreams = append(result.Upstreams, report)
		}
	}
	groups := make([]string, 0, len(cfg.Groups))
	for n := range cfg.Groups {
		groups = append(groups, n)
	}
	sort.Strings(groups)
	for _, n := range groups {
		g := cfg.Groups[n]
		if name != "" && !slices.Contains(g.Subscriptions, name) && !slices.Contains(g.Upstreams, name) {
			continue
		}
		result.Groups = append(result.Groups, statusForGroup(n, g, cfg.Upstreams, ready, upstreamReady))
	}
	if asJSON {
		return json.NewEncoder(out).Encode(result)
	}
	for _, s := range result.Subscriptions {
		fmt.Fprintf(out, "Subscription %s (%s): ", s.Name, s.Provider)
		if s.Ready {
			fmt.Fprintln(out, "ready")
			if s.Usage != nil {
				if s.Usage.Account != "" {
					fmt.Fprintln(out, "  Account:", s.Usage.Account)
				}
				if s.Usage.Credits != "" {
					fmt.Fprintln(out, "  Credits:", s.Usage.Credits)
				}
				if s.Usage.Plan != "" {
					fmt.Fprintln(out, "  Plan:", s.Usage.Plan)
				}
				for _, w := range s.Usage.Windows {
					fmt.Fprintf(out, "  %s: %.1f%% used", w.Name, w.UsedPercent)
					if !w.ResetsAt.IsZero() {
						fmt.Fprint(out, ", resets ", w.ResetsAt.Local().Format(time.RFC3339))
					}
					fmt.Fprintln(out)
				}
			}
		} else {
			fmt.Fprintln(out, s.Error)
		}
	}
	for _, u := range result.Upstreams {
		fmt.Fprintf(out, "Upstream %s (%s): ", u.Name, u.Provider)
		if u.Ready {
			fmt.Fprintln(out, "ready")
		} else {
			fmt.Fprintln(out, u.Error)
		}
		for _, model := range u.Models {
			fmt.Fprintln(out, "  Model:", model)
		}
	}
	for _, g := range result.Groups {
		rule := "all"
		models := cfg.Groups[g.Name].Models
		if models != nil {
			if len(models.Only) > 0 {
				rule = fmt.Sprintf("only (%d)", len(models.Only))
			} else {
				rule = fmt.Sprintf("deny (%d)", len(models.Deny))
			}
		}
		if g.Upstreams == 0 {
			fmt.Fprintf(out, "Group %s: %d/%d ready, strategy %s, models %s\n", g.Name, g.ReadySubscriptions, g.Subscriptions, g.Strategy, rule)
		} else {
			fmt.Fprintf(out, "Group %s: %d/%d subscriptions and %d/%d upstreams ready, strategy %s, models %s\n",
				g.Name, g.ReadySubscriptions, g.Subscriptions, g.ReadyUpstreams, g.Upstreams, g.Strategy, rule)
		}
	}
	return nil
}

func statusForGroup(n string, g config.Group, upstreams map[string]config.Upstream, ready, upstreamReady map[string]bool) groupReport {
	r := groupReport{
		Name: n, Strategy: g.Strategy, Models: g.Models,
		Subscriptions: len(g.Subscriptions), Upstreams: len(g.Upstreams),
	}
	if g.Models == nil {
		r.Models = "all"
	} else {
		r.ModelCount = len(g.Models.Only) + len(g.Models.Deny)
	}
	allowedLocal := 0
	for _, upstream := range g.Upstreams {
		allowed := false
		for model := range upstreams[upstream].Models {
			if g.Models.Allows(model) {
				allowed = true
				allowedLocal++
			}
		}
		if allowed && upstreamReady[upstream] {
			r.ReadyUpstreams++
		}
	}
	// In a mixed group, the validated literal allowlist assigns every ID not
	// owned by a configured group upstream to the ChatGPT subscriptions.
	if len(g.Upstreams) == 0 || (g.Models != nil && len(g.Models.Only) > allowedLocal) {
		for _, s := range g.Subscriptions {
			if ready[s] {
				r.ReadySubscriptions++
			}
		}
	}
	if len(g.Subscriptions) == 0 {
		r.ModelCount = allowedLocal
	}
	r.Ready = r.ReadySubscriptions > 0 || r.ReadyUpstreams > 0
	return r
}
