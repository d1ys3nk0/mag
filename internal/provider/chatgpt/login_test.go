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
[ "$CODEX_HOME" != "$ORIGINAL_HOME" ]
[ . -ef "$CODEX_HOME" ]
[ -z "${CODEX_REFRESH_TOKEN_URL_OVERRIDE-}" ]
[ -z "${OPENAI_API_KEY-}" ]
[ -z "${STP_API_KEY-}" ]
printf '%%s' "$CODEX_HOME" > "$TEST_MARKER"
umask 077
cat > auth.json <<'AUTH'
%s
AUTH
`, expectedArgs, fixtureAuth(time.Now().Add(time.Hour)))
			if err := os.WriteFile(filepath.Join(bin, "codex"), []byte(fake), 0700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("CODEX_HOME", original)
			t.Setenv("ORIGINAL_HOME", original)
			t.Setenv("TEST_MARKER", marker)
			t.Setenv("CODEX_REFRESH_TOKEN_URL_OVERRIDE", "https://example.test")
			t.Setenv("OPENAI_API_KEY", "synthetic-api-key")
			t.Setenv("STP_API_KEY", "synthetic-local-key")
			store := new(memoryStore)
			client := New(store)
			if err := client.Login(t.Context(), method, ""); err != nil {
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
