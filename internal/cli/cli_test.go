package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/d1ys3nk0/stp/internal/cli"
)

func TestProfileLifecycle(t *testing.T) {
	t.Setenv("STP_HOME", t.TempDir())
	t.Setenv("STP_CREDENTIAL_STORE", "file")
	var output bytes.Buffer
	command := func(args ...string) error {
		output.Reset()
		return cli.Run(context.Background(), args, &output, &output)
	}
	if err := command("add", "main", "-p", "chatgpt"); err != nil {
		t.Fatal(err)
	}
	if err := command("list", "--json"); err != nil {
		t.Fatal(err)
	}
	var entries []struct {
		Name, Provider string
		Authenticated  bool
	}
	if err := json.Unmarshal(output.Bytes(), &entries); err != nil || len(entries) != 1 || entries[0].Name != "main" || entries[0].Provider != "chatgpt" || entries[0].Authenticated {
		t.Fatalf("unexpected list %s: %v", output.String(), err)
	}
	for _, args := range []string{"add main -p chatgpt", "add another -p unknown", "run main", "auth main --web --device", "auth main --file missing", "run main --port 65536", "del main extra"} {
		if err := command(strings.Fields(args)...); err == nil {
			t.Errorf("accepted %q", args)
		}
	}
	if err := command("status", "main", "--json"); err != nil || !json.Valid(output.Bytes()) {
		t.Fatalf("status: %v %s", err, output.String())
	}
	if err := command("del", "main"); err != nil {
		t.Fatal(err)
	}
	if err := command("list", "--json"); err != nil || strings.TrimSpace(output.String()) != "[]" {
		t.Fatalf("after delete: %s %v", output.String(), err)
	}
}

func TestKeyOptIn(t *testing.T) {
	t.Setenv("STP_HOME", t.TempDir())
	t.Setenv("STP_API_KEY", "")
	var output bytes.Buffer
	err := cli.Run(context.Background(), []string{"run", "main", "--require-api-key"}, &output, &output)
	if err == nil || !strings.Contains(err.Error(), "STP_API_KEY") {
		t.Fatalf("missing key: %v", err)
	}
}
