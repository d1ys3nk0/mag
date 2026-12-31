package cli_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/cli"
	"github.com/d1ys3nk0/mag/internal/subscription"
)

func TestValidateConfigurationOffline(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  default: {subscriptions: [main], strategy: round-robin}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MAG_HOME", filepath.Join(dir, "state"))
	t.Setenv("MAG_CONFIG_PATH", path)
	t.Setenv("MAG_CONFIG_BSF", "")
	var output bytes.Buffer
	if err := cli.Run(context.Background(), []string{"validate"}, &output, &output); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) {
		t.Fatalf("validate touched state: %v", err)
	}
}

func TestValidateBase64Configuration(t *testing.T) {
	const document = "subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  default: {subscriptions: [main], strategy: round-robin}\n"
	encoded := base64.StdEncoding.EncodeToString([]byte(document))

	for _, tc := range []struct {
		name, value, wantError string
		setPath                bool
	}{
		{name: "Base64 YAML", value: encoded},
		{name: "invalid Base64", value: "invalid!", wantError: "MAG_CONFIG_BSF"},
		{name: "invalid YAML", value: base64.StdEncoding.EncodeToString([]byte("groups: [")), wantError: "config:"},
		{name: "both sources", value: encoded, setPath: true, wantError: "set only one of MAG_CONFIG_PATH and MAG_CONFIG_BSF"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("MAG_CONFIG_PATH", filepath.Join(t.TempDir(), "config.yaml"))
			if !tc.setPath {
				if err := os.Unsetenv("MAG_CONFIG_PATH"); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("MAG_CONFIG_BSF", tc.value)
			t.Setenv("MAG_CONFIG", "removed-legacy-value")
			var output bytes.Buffer
			err := cli.Run(t.Context(), []string{"validate"}, &output, &output)
			if tc.wantError == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("expected error containing %q, got %v", tc.wantError, err)
			}
		})
	}
}

func TestRemovedConfigFlagPointsToEnvironment(t *testing.T) {
	for _, args := range [][]string{{"--config", "config.yaml", "validate"}, {"--config=config.yaml", "validate"}} {
		var output bytes.Buffer
		err := cli.Run(t.Context(), args, &output, &output)
		if err == nil || !strings.Contains(err.Error(), "MAG_CONFIG_PATH or MAG_CONFIG_BSF") {
			t.Errorf("%v: %v", args, err)
		}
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
	t.Setenv("MAG_CONFIG_PATH", path)
	var output bytes.Buffer
	if err := cli.Run(context.Background(), []string{"validate"}, &output, &output); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := cli.Run(context.Background(), []string{"--help"}, &output, &output); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "MAG_CONFIG_PATH or MAG_CONFIG_BSF") || strings.Contains(output.String(), "--config") || strings.Contains(output.String(), "mag migrate") {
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

func TestAuthRejectsMultipleSecretSources(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	config := "subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  default: {subscriptions: [main], strategy: round-robin}\n"
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MAG_HOME", filepath.Join(dir, "state"))
	t.Setenv("MAG_CONFIG_PATH", path)
	t.Setenv("MAG_CONFIG_BSF", "")
	var output bytes.Buffer
	err := cli.Run(t.Context(), []string{"auth", "main", "--file", "missing", "--env", "MAG_TEST_AUTH"}, &output, &output)
	if err == nil || !strings.Contains(err.Error(), "choose exactly one") {
		t.Fatalf("multiple auth sources were not rejected: %v", err)
	}
}

func TestAuthImportsEnvironmentDocument(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	config := "subscriptions:\n  main: {provider: chatgpt}\ngroups:\n  default: {subscriptions: [main], strategy: round-robin}\n"
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MAG_HOME", filepath.Join(dir, "state"))
	t.Setenv("MAG_CONFIG_PATH", path)
	t.Setenv("MAG_CONFIG_BSF", "")
	t.Setenv("MAG_CREDENTIAL_STORE", "file")
	const account = "synthetic-account"
	claims := fmt.Sprintf(`{"exp":%d,"https://api.openai.com/auth":{"chatgpt_account_id":%q}}`, time.Now().Add(time.Hour).Unix(), account)
	token := "e30." + base64.RawURLEncoding.EncodeToString([]byte(claims)) + ".synthetic"
	doc := fmt.Sprintf(`{"auth_mode":"chatgpt","tokens":{"access_token":%q,"refresh_token":"synthetic-refresh","account_id":%q}}`, token, account)
	t.Setenv("MAG_TEST_AUTH_DOCUMENT", doc)
	var output bytes.Buffer
	if err := cli.Run(t.Context(), []string{"auth", "main", "--env", "MAG_TEST_AUTH_DOCUMENT"}, &output, &output); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output.String(), token) {
		t.Fatal("auth output disclosed the credential")
	}
	t.Setenv("MAG_TEST_AUTH_DOCUMENT", "")
	manager, err := subscription.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	session, err := manager.Read("main", "chatgpt")
	if err != nil {
		t.Fatal(err)
	}
	headers, _, err := session.Client.Authorization(t.Context())
	if err != nil || headers.Get("ChatGPT-Account-ID") != account {
		t.Fatalf("import did not persist the credentials: %v", err)
	}
}
