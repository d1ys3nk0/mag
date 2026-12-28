package secret_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/d1ys3nk0/mag/internal/secret"
)

func TestLoadSecretFromEitherSource(t *testing.T) {
	const name = "MAG_TEST_SECRET"
	const fixture = "example-auth-value"
	t.Setenv(name, fixture+"\n")
	path := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(path, []byte(fixture+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, source := range []struct{ env, file string }{{env: name}, {file: path}} {
		data, err := secret.Read(source.env, source.file, 64)
		if err != nil || string(data) != fixture+"\n" {
			t.Fatal("secret input was altered or rejected")
		}
		token, err := secret.Token(source.env, source.file)
		if err != nil || token != fixture {
			t.Fatal("bearer token was altered or rejected")
		}
	}
}

func TestRejectInvalidSecretWithoutExposingValue(t *testing.T) {
	const name = "MAG_TEST_INVALID_SECRET"
	const fixture = "synthetic bad-token"
	t.Setenv(name, fixture)
	t.Setenv("MAG_TEST_EMPTY_SECRET", "")
	temp := t.TempDir()
	path := filepath.Join(temp, "secret")
	if err := os.WriteFile(path, []byte(fixture), 0600); err != nil {
		t.Fatal(err)
	}
	for _, source := range []struct{ env, file string }{
		{},
		{env: name, file: path},
		{env: "bad name"},
		{env: "MAG_TEST_MISSING_SECRET"},
		{env: "MAG_TEST_EMPTY_SECRET"},
		{env: name},
		{file: path},
		{file: filepath.Join(temp, "missing")},
		{file: temp},
	} {
		token, err := secret.Token(source.env, source.file)
		if token != "" || err == nil || strings.Contains(err.Error(), fixture) {
			t.Fatal("invalid secret was accepted or disclosed")
		}
	}
	for _, source := range []struct{ env, file string }{{env: name}, {file: path}} {
		if data, err := secret.Read(source.env, source.file, 1); len(data) != 0 || err == nil {
			t.Fatal("oversized secret accepted")
		}
	}
}
