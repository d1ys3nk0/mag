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
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/state"
	"github.com/d1ys3nk0/mag/internal/subscription"
	accounting "github.com/d1ys3nk0/mag/internal/usage"
)

type UsageReport = accounting.Report

func usageStore(ctx context.Context, configPath string) (*accounting.Store, *state.Store, string, error) {
	cfg, err := config.Load(configPath)
	usageCfg := config.DefaultUsageConfig()
	if err == nil {
		usageCfg = cfg.Usage
	} else if configPath != "./config.yaml" || os.Getenv("MAG_CONFIG") != "" || !errors.Is(err, os.ErrNotExist) {
		return nil, nil, "", err
	}
	root, err := subscription.StateRoot()
	if err != nil {
		return nil, nil, "", err
	}
	db, err := state.Open(root)
	if err != nil {
		return nil, nil, "", err
	}
	store, err := accounting.Open(ctx, db, usageCfg)
	if err != nil {
		_ = db.Close()
		return nil, nil, "", err
	}
	return store, db, root, nil
}

func limits(ctx context.Context, configPath string, args []string, out io.Writer) error {
	invalid := errors.New("invalid arguments for limits, see mag limits --help")
	if len(args) == 0 {
		return invalid
	}
	cmd, rest := args[0], args[1:]
	flags := flag.NewFlagSet("limits "+cmd, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var username, keyID, model, service, unit, period, amount string
	var asJSON bool
	switch cmd {
	case "set", "list":
		flags.StringVar(&username, "user", "", "")
		flags.StringVar(&keyID, "key", "", "")
		flags.BoolVar(&asJSON, "json", false, "")
		if cmd == "set" {
			flags.StringVar(&model, "model", "", "")
			flags.StringVar(&service, "service", "", "")
			flags.StringVar(&unit, "unit", "", "")
			flags.StringVar(&period, "period", "", "")
			flags.StringVar(&amount, "limit", "", "")
		}
		if err := flags.Parse(rest); err != nil || flags.NArg() != 0 || (username != "" && keyID != "") {
			return invalid
		}
		if cmd == "set" && (username == "" && keyID == "" || amount == "" || unit == "") {
			return invalid
		}
	case "remove", "release":
		if len(rest) != 1 || rest[0] == "" || strings.HasPrefix(rest[0], "-") {
			return invalid
		}
	default:
		return invalid
	}

	store, db, root, err := usageStore(ctx, configPath)
	if err != nil {
		return err
	}
	defer db.Close()
	switch cmd {
	case "remove":
		return store.Remove(ctx, rest[0])
	case "release":
		return store.UpdateJob(ctx, rest[0], "released")
	}

	registry := clientkey.FromStore(root, db)
	var subject accounting.Subject
	if username != "" {
		user, err := registry.User(username)
		if err != nil {
			return err
		}
		subject.UserID = user.ID
	}
	if keyID != "" {
		key, err := registry.Key(keyID)
		if err != nil {
			return err
		}
		subject.BudgetID = key.BudgetID()
	}

	if cmd == "set" {
		n, err := strconv.ParseFloat(amount, 64)
		if err != nil {
			return errors.New("invalid --limit value")
		}
		limit, err := store.Set(ctx, accounting.Limit{UserID: subject.UserID, BudgetID: subject.BudgetID, Model: model,
			Service: service, Unit: unit, Period: period, Maximum: n})
		if err != nil {
			return err
		}
		if asJSON {
			return json.NewEncoder(out).Encode(limit)
		}
		_, err = fmt.Fprintln(out, limit.ID)
		return err
	}

	balances, err := store.Balances(ctx, subject, time.Now())
	if err != nil {
		return err
	}
	if asJSON {
		return json.NewEncoder(out).Encode(balances)
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	printBalances(w, balances)
	return w.Flush()
}

func inspectUsage(ctx context.Context, configPath, userID, keyID, budgetID, period string) (UsageReport, error) {
	if period == "" {
		period = "monthly"
	}
	if !accounting.ValidPeriod(period) {
		return UsageReport{}, fmt.Errorf("invalid --period %q", period)
	}
	store, db, root, err := usageStore(ctx, configPath)
	if err != nil {
		return UsageReport{}, err
	}
	defer db.Close()
	var ids []string
	if keyID == "" && period == "lifetime" {
		registry := clientkey.FromStore(root, db)
		keys, err := registry.UserKeys(userID)
		if err != nil {
			return UsageReport{}, err
		}
		for _, k := range keys {
			ids = append(ids, k.ID)
		}
	}
	return store.Report(ctx, accounting.Subject{UserID: userID, KeyID: keyID, BudgetID: budgetID}, period, time.Now(), ids)
}

func printBalances(w *tabwriter.Writer, balances []accounting.Balance) {
	fmt.Fprintln(w, "ID\tSubject\tScope\tUnit\tPeriod\tUsed / Limit\tRemaining\tUsed %\tReset")
	for _, b := range balances {
		subject, scope, next, percent := b.UserID, "Global", "—", "—"
		if b.BudgetID != "" {
			subject = b.BudgetID
		}
		if b.Model != "" {
			scope = b.Model
		} else if b.Service != "" {
			scope = b.Service
		}
		if b.ResetsAt != nil {
			next = b.ResetsAt.Format("2006-01-02 15:04 MST")
		}
		if b.Utilization != nil {
			percent = strconv.FormatFloat(*b.Utilization, 'f', 1, 64)
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s / %s\t%s\t%s\t%s\n",
			b.ID, subject, scope, b.Unit, b.Period, formatUsage(b.Used), formatUsage(b.Maximum), formatUsage(b.Remaining), percent, next)
	}
}

func formatUsage(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

func sortedUsageKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func printUsageSummary(w *tabwriter.Writer, summary *accounting.Summary) {
	fmt.Fprintf(w, "  Requests\t%d\n", summary.Requests)
	for _, outcome := range sortedUsageKeys(summary.Outcomes) {
		fmt.Fprintf(w, "  %s\t%d\n", outcome, summary.Outcomes[outcome])
	}
	for _, unit := range sortedUsageKeys(summary.Units) {
		fmt.Fprintf(w, "  %s\t%s\n", unit, formatUsage(summary.Units[unit]))
	}
	if len(summary.Models) != 0 {
		fmt.Fprintln(w, "\nModels\tRequests\tInput\tOutput")
		for _, model := range sortedUsageKeys(summary.Models) {
			m := summary.Models[model]
			fmt.Fprintf(w, "  %s\t%d\t%s\t%s\n", model, m.Requests, usageUnit(m.Units, "input"), usageUnit(m.Units, "output"))
		}
	}
	if len(summary.Services) != 0 {
		fmt.Fprintln(w, "\nServices\tUnit\tUsed")
		for _, service := range sortedUsageKeys(summary.Services) {
			units := summary.Services[service].Units
			for _, unit := range sortedUsageKeys(units) {
				fmt.Fprintf(w, "  %s\t%s\t%s\n", service, unit, formatUsage(units[unit]))
			}
		}
	}
	if len(summary.Gaps) != 0 {
		fmt.Fprintln(w, "\nAccounting gaps")
		for _, unit := range sortedUsageKeys(summary.Gaps) {
			fmt.Fprintf(w, "  %s\t%d\n", unit, summary.Gaps[unit])
		}
	}
}

func usageUnit(units map[string]float64, unit string) string {
	n, exists := units[unit]
	if !exists {
		return "—"
	}
	return formatUsage(n)
}

func writeUsage(out io.Writer, report UsageReport) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintf(w, "\nUsage · %s (%s)\n", report.Period, report.Timezone)
	printUsageSummary(w, report.Usage)
	if report.RotationUsage != nil {
		fmt.Fprintln(w, "\nShared rotation budget usage")
		printUsageSummary(w, report.RotationUsage)
	}
	if report.Historical != nil {
		if report.Historical.Metrics != nil {
			fmt.Fprintln(w, "\nHistorical lifetime · gateway metrics at activation")
			printUsageSummary(w, report.Historical.Metrics)
		}
		if report.Historical.Jobs != nil {
			fmt.Fprintln(w, "\nHistorical lifetime · service jobs submitted before activation")
			printUsageSummary(w, report.Historical.Jobs)
		}
	}
	fmt.Fprintln(w, "\nLimits")
	printBalances(w, report.Limits)
	if len(report.ActiveJobs) != 0 {
		fmt.Fprintln(w, "\nActive jobs\tService\tStatus\tStarted\tUncertain until")
		for _, job := range report.ActiveJobs {
			starts, expires := "unknown", "—"
			if job.StartedAt != nil {
				starts = job.StartedAt.Format(time.RFC3339)
			}
			if job.ExpiresAt != nil {
				expires = job.ExpiresAt.Format(time.RFC3339)
			}
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", job.ID, job.Service, job.Status, starts, expires)
		}
	}
	return w.Flush()
}
