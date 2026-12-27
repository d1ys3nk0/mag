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
	"sort"
	"time"

	"github.com/d1ys3nk0/mag/internal/buildinfo"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/credential"
	"github.com/d1ys3nk0/mag/internal/provider"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

const usage = `Usage:
  mag [--config PATH] run
  mag [--config PATH] validate
  mag [--config PATH] auth NAME (--web | --device | --file PATH)
  mag [--config PATH] logout NAME
  mag [--config PATH] status [NAME] [--json]
  mag [--config PATH] keys create --name NAME --group GROUP [--group GROUP ...] [--service [--legacy-group GROUP]]
  mag keys rotate ID
  mag keys list
  mag keys revoke ID
  mag migrate --stp-home PATH --mag-home PATH [--stp-alias NAME --mag-alias NAME] [--rollback]
  mag version`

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
	if cmd != "run" && cmd != "validate" && cmd != "auth" && cmd != "logout" && cmd != "status" && cmd != "migrate" && cmd != "keys" {
		return errors.New("unknown command, see mag --help")
	}
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		_, err := fmt.Fprintln(out, usage)
		return err
	}
	if cmd == "keys" {
		return keys(configPath, args, out)
	}
	if cmd == "migrate" {
		return migrate(args, out)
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
	var file string
	if cmd == "auth" {
		flags.BoolVar(&web, "web", false, "")
		flags.BoolVar(&device, "device", false, "")
		flags.StringVar(&file, "file", "", "")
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
		return runServer(ctx, m, cfg, diagnostics)
	}
	if cmd == "auth" {
		sub, ok := cfg.Subscriptions[name]
		if !ok {
			return fmt.Errorf("subscription %q is not configured", name)
		}
		method := ""
		switch {
		case web && !device && file == "":
			method = "web"
		case device && !web && file == "":
			method = "device"
		case !web && !device && file != "":
			method = "file"
		default:
			return errors.New("choose exactly one of --web, --device or --file PATH")
		}
		s, err := m.Acquire(name, sub.Provider)
		if err != nil {
			return err
		}
		defer s.Close()
		if method == "file" {
			fmt.Fprintln(diagnostics, "Importing a copy. Avoid refreshing the same session in another client.")
		}
		return s.Client.Login(ctx, method, file)
	}
	return showStatus(ctx, m, cfg, name, asJSON, out)
}

func migrate(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("migrate", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	stp := flags.String("stp-home", "", "")
	mag := flags.String("mag-home", "", "")
	rollback := flags.Bool("rollback", false, "")
	stpAlias := flags.String("stp-alias", "", "")
	magAlias := flags.String("mag-alias", "", "")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || *stp == "" || *mag == "" {
		return errors.New("use mag migrate --stp-home PATH --mag-home PATH [--stp-alias NAME --mag-alias NAME] [--rollback]")
	}
	if err := credential.MigrateAlias(*stp, *mag, *rollback, *stpAlias, *magAlias); err != nil {
		return err
	}
	_, err := fmt.Fprintln(out, "State transfer complete")
	return err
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
	ModelCount         int    `json:"model_count"`
}
type statusReport struct {
	Subscriptions []subscriptionReport `json:"subscriptions"`
	Groups        []groupReport        `json:"groups"`
}

func showStatus(ctx context.Context, m *subscription.Manager, cfg *config.Config, name string, asJSON bool, out io.Writer) error {
	if name != "" {
		if _, ok := cfg.Subscriptions[name]; !ok {
			return fmt.Errorf("subscription %q is not configured", name)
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
		busy := errors.Is(err, subscription.ErrBusy)
		if busy {
			s, err = m.Read(n, sub.Provider)
		}
		if err == nil {
			var usage provider.Status
			if busy {
				usage, err = s.Client.ReadStatus(ctx)
			} else {
				usage, err = s.Client.Status(ctx)
			}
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
	groups := make([]string, 0, len(cfg.Groups))
	for n := range cfg.Groups {
		groups = append(groups, n)
	}
	sort.Strings(groups)
	for _, n := range groups {
		g := cfg.Groups[n]
		if name != "" {
			found := false
			for _, s := range g.Subscriptions {
				if s == name {
					found = true
				}
			}
			if !found {
				continue
			}
		}
		r := groupReport{Name: n, Strategy: g.Strategy, Models: g.Models, Subscriptions: len(g.Subscriptions)}
		if g.Models == nil {
			r.Models = "all"
		} else {
			r.ModelCount = len(g.Models.Only) + len(g.Models.Deny)
		}
		for _, s := range g.Subscriptions {
			if ready[s] {
				r.ReadySubscriptions++
			}
		}
		r.Ready = r.ReadySubscriptions > 0
		result.Groups = append(result.Groups, r)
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
		fmt.Fprintf(out, "Group %s: %d/%d ready, strategy %s, models %s\n", g.Name, g.ReadySubscriptions, g.Subscriptions, g.Strategy, rule)
	}
	return nil
}
