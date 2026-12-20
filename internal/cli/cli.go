// Package cli implements the stp command line.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/d1ys3nk0/stp/internal/buildinfo"
	"github.com/d1ys3nk0/stp/internal/profile"
	"github.com/d1ys3nk0/stp/internal/provider"
	"github.com/d1ys3nk0/stp/internal/provider/chatgpt"
)

const usage = `Usage:
  stp add NAME -p chatgpt
  stp auth NAME (--web | --device | --file PATH)
  stp status NAME [--json]
  stp list [--json]
  stp del NAME
  stp run NAME [--host 127.0.0.1] [--port 8080] [--require-api-key]
  stp version

Client authentication is off by default. --require-api-key reads STP_API_KEY.`

var providers = map[string]func(provider.Store) provider.Client{
	"chatgpt": func(s provider.Store) provider.Client { return chatgpt.New(s) },
}

func isHelp(arg string) bool { return arg == "-h" || arg == "--help" }

func Run(ctx context.Context, args []string, out, diagnostics io.Writer) error {
	if len(args) == 0 || args[0] == "help" || isHelp(args[0]) || (len(args) == 2 && isHelp(args[1])) {
		_, err := fmt.Fprintln(out, usage)
		return err
	}
	cmd, args := args[0], args[1:]
	if cmd == "version" || cmd == "--version" {
		if len(args) != 0 {
			return errors.New("version takes no arguments")
		}
		_, err := fmt.Fprintln(out, buildinfo.String())
		return err
	}
	var name string
	switch cmd {
	case "add", "auth", "status", "del", "run":
		if len(args) == 0 {
			return fmt.Errorf("%s requires a profile name", cmd)
		}
		name, args = args[0], args[1:]
	case "list":
	default:
		return errors.New("unknown command, see stp --help")
	}
	flags := flag.NewFlagSet(cmd, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var asJSON, web, device bool
	var kind, file string
	var opts serverOptions
	switch cmd {
	case "add":
		flags.StringVar(&kind, "p", "", "provider")
		flags.StringVar(&kind, "provider", "", "provider")
	case "auth":
		flags.BoolVar(&web, "web", false, "browser login")
		flags.BoolVar(&device, "device", false, "device login")
		flags.StringVar(&file, "file", "", "Codex auth file")
	case "status", "list":
		flags.BoolVar(&asJSON, "json", false, "JSON output")
	case "run":
		flags.StringVar(&opts.host, "host", "127.0.0.1", "listen address")
		flags.IntVar(&opts.port, "port", 8080, "listen port")
		flags.BoolVar(&opts.requireKey, "require-api-key", false, "require STP_API_KEY")
	}
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		_, err = fmt.Fprintln(out, usage)
		return err
	} else if err != nil || flags.NArg() != 0 {
		return fmt.Errorf("invalid arguments for %s, see stp --help", cmd)
	}
	if cmd == "run" {
		if err := opts.validate(); err != nil {
			return err
		}
	}
	m, err := profile.Open()
	if err != nil {
		return err
	}
	switch cmd {
	case "add":
		if providers[kind] == nil {
			return errors.New("specify a supported provider with -p chatgpt")
		}
		return m.Add(name, kind)
	case "del":
		return m.Delete(name)
	case "list":
		entries, err := m.List()
		if err != nil {
			return err
		}
		if entries == nil {
			entries = []profile.Info{}
		}
		if asJSON {
			return json.NewEncoder(out).Encode(entries)
		}
		for _, entry := range entries {
			fmt.Fprintf(out, "%s\t%s\t%s\n", entry.Name, entry.Provider, authLabel(entry.Authenticated))
		}
		return nil
	}
	p, err := m.Acquire(name)
	busy := errors.Is(err, profile.ErrBusy)
	if busy && cmd == "status" {
		p, err = m.Read(name)
	}
	if errors.Is(err, profile.ErrBusy) {
		return fmt.Errorf("stop the active process for %q first: %w", name, err)
	}
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("profile %q does not exist", name)
	}
	if err != nil {
		return fmt.Errorf("open profile %q: %w", name, err)
	}
	defer p.Close()
	factory := providers[p.Provider]
	if factory == nil {
		return errors.New("unsupported profile provider")
	}
	client := factory(p)
	switch cmd {
	case "auth":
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
		if method == "file" {
			fmt.Fprintln(diagnostics, "Importing a copy. Avoid refreshing the same session in another client.")
		}
		return client.Login(ctx, method, file)
	case "status":
		result := report{Name: name, Provider: p.Provider}
		if _, err := p.Load(); err == nil {
			if busy {
				result.Status, err = client.ReadStatus(ctx)
			} else {
				result.Status, err = client.Status(ctx)
			}
			if err != nil {
				return err
			}
			result.Authenticated = true
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return result.print(out, asJSON)
	default:
		return serve(ctx, client, opts, diagnostics)
	}
}

type report struct {
	Name          string `json:"name"`
	Provider      string `json:"provider"`
	Authenticated bool   `json:"authenticated"`
	provider.Status
}

func authLabel(ok bool) string {
	if ok {
		return "credentials stored"
	}
	return "not authenticated"
}

func (r report) print(out io.Writer, asJSON bool) error {
	if asJSON {
		return json.NewEncoder(out).Encode(r)
	}
	fmt.Fprintf(out, "Profile: %s\nProvider: %s\n", r.Name, r.Provider)
	if !r.Authenticated {
		_, err := fmt.Fprintln(out, "Authentication: not authenticated")
		return err
	}
	fmt.Fprintln(out, "Authentication: valid")
	if r.Account != "" {
		fmt.Fprintln(out, "Account:", r.Account)
	}
	if r.Plan != "" {
		fmt.Fprintln(out, "Subscription:", r.Plan)
	}
	if r.Credits != "" {
		fmt.Fprintln(out, "Credits:", r.Credits)
	}
	if len(r.Windows) == 0 {
		fmt.Fprintln(out, "Limits unavailable")
	}
	for _, w := range r.Windows {
		fmt.Fprintf(out, "%s: %.1f%% used", w.Name, w.UsedPercent)
		if !w.ResetsAt.IsZero() {
			fmt.Fprint(out, ", resets ", w.ResetsAt.Local().Format(time.RFC3339))
		}
		fmt.Fprintln(out)
	}
	return nil
}
