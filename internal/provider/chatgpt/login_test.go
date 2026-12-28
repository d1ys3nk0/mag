package chatgpt

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestCodexLoginUsesIsolatedHome(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fake Codex uses a POSIX shell")
	}
	for _, method := range []string{"web", "device"} {
		t.Run(method, func(t *testing.T) {
			bin := t.TempDir()
			original := t.TempDir()
			marker := filepath.Join(bin, "used-home")
			expectedArgs := `login --config cli_auth_credentials_store="file"`
			if method == "device" {
				expectedArgs += " --device-auth"
			}
			fake := fmt.Sprintf(`#!/bin/sh
set -eu
[ "$*" = '%s' ]
[ "$CODEX_HOME" != %q ]
[ . -ef "$CODEX_HOME" ]
[ -z "${CODEX_REFRESH_TOKEN_URL_OVERRIDE-}" ]
[ -z "${OPENAI_API_KEY-}" ]
[ -z "${MAG_API_KEY-}" ]
[ -z "${INFERENCE_SERVICE_AUTH-}" ]
[ -z "${BROWSER-}" ]
printf '%%s' "$CODEX_HOME" > %q
umask 077
cat > auth.json <<'AUTH'
%s
AUTH
`, expectedArgs, original, marker, fixtureAuth(time.Now().Add(time.Hour)))
			if err := os.WriteFile(filepath.Join(bin, "codex"), []byte(fake), 0700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("CODEX_HOME", original)
			t.Setenv("INFERENCE_SERVICE_AUTH", "synthetic-upstream-token")
			t.Setenv("BROWSER", "synthetic-allowed-name-token")
			t.Setenv("CODEX_REFRESH_TOKEN_URL_OVERRIDE", "https://example.test")
			t.Setenv("OPENAI_API_KEY", "synthetic-api-key")
			t.Setenv("MAG_API_KEY", "synthetic-local-key")
			store := new(memoryStore)
			client := New(store)
			if err := client.Login(WithLoginSecretNames(t.Context(), []string{"BROWSER"}), method, ""); err != nil {
				t.Fatal(err)
			}
			used, err := os.ReadFile(marker)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(string(used)); !os.IsNotExist(err) {
				t.Fatal("temporary credential home still exists")
			}
			entries, err := os.ReadDir(original)
			if err != nil || len(entries) != 0 {
				t.Fatal("existing credential home was modified")
			}
			headers, _, err := client.Authorization(t.Context())
			if err != nil || headers.Get("ChatGPT-Account-ID") != "example-account" {
				t.Fatalf("login did not import credentials: %v", err)
			}
		})
	}
}

func TestLoginImportsEnvironmentCredentials(t *testing.T) {
	t.Setenv("MAG_TEST_AUTH_DOCUMENT", string(fixtureAuth(time.Now().Add(time.Hour))))
	store := new(memoryStore)
	client := New(store)
	if err := client.Login(t.Context(), "env", "MAG_TEST_AUTH_DOCUMENT"); err != nil {
		t.Fatal(err)
	}
	// The import is persisted, and ordinary startup does not consult the import environment.
	t.Setenv("MAG_TEST_AUTH_DOCUMENT", "invalid replacement")
	headers, _, err := New(store).Authorization(t.Context())
	if err != nil || headers.Get("ChatGPT-Account-ID") != "example-account" {
		t.Fatalf("persisted credentials are unavailable: %v", err)
	}
}
