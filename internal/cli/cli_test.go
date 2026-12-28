package cli_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/d1ys3nk0/mag/internal/cli"
)

func TestValidateConfigurationOffline(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  default: {subscriptions: [main], strategy: round-robin}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MAG_HOME", filepath.Join(dir, "state"))
	var output bytes.Buffer
	if err := cli.Run(context.Background(), []string{"--config", path, "validate"}, &output, &output); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) {
		t.Fatalf("validate touched state: %v", err)
	}
}

func TestRemovedCommandsPointToConfiguration(t *testing.T) {
	for _, args := range [][]string{{"add", "main"}, {"del", "main"}, {"list"}, {"run", "main"}} {
		var output bytes.Buffer
		err := cli.Run(context.Background(), args, &output, &output)
		if err == nil || !strings.Contains(err.Error(), "config") {
			t.Errorf("%v: %v", args, err)
		}
	}
}

func TestMAGIdentityAndConfiguration(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  default: {subscriptions: [main], strategy: round-robin}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MAG_CONFIG", path)
	var output bytes.Buffer
	if err := cli.Run(context.Background(), []string{"validate"}, &output, &output); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := cli.Run(context.Background(), []string{"--help"}, &output, &output); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "mag [--config PATH]") || strings.Contains(output.String(), "mag migrate") {
		t.Fatalf("unexpected help: %s", output.String())
	}
}

func TestStateMigrationCommandIsUnavailable(t *testing.T) {
	var output bytes.Buffer
	err := cli.Run(context.Background(), []string{"migrate"}, &output, &output)
	if err == nil || !strings.Contains(err.Error(), "unknown command") {
		t.Fatalf("expected unknown command, got %v", err)
	}
}
