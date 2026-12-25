package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestMigrateRepeatedAndRestoresCurrentState(t *testing.T) {
	parent := t.TempDir()
	stp, mag := filepath.Join(parent, "stp"), filepath.Join(parent, "mag")
	dir := filepath.Join(stp, "credentials")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{"work.backend": "file", "work.json": "synthetic original"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	args := []string{"migrate", "--stp-home", stp, "--mag-home", mag}
	migrate := func(args []string) {
		t.Helper()
		var output bytes.Buffer
		if err := Run(context.Background(), args, &output, &output); err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(output.Bytes(), []byte("synthetic original")) {
			t.Fatal("migration exposed credential data")
		}
	}
	migrate(args)
	magCredential := filepath.Join(mag, "credentials", "work.json")
	if got, err := os.ReadFile(magCredential); err != nil || string(got) != "synthetic original" {
		t.Fatalf("destination credential mismatch: %v", err)
	}
	if err := os.WriteFile(magCredential, []byte("synthetic rotated"), 0600); err != nil {
		t.Fatal(err)
	}
	migrate(args)
	migrate(append(args, "--rollback"))
	if got, err := os.ReadFile(filepath.Join(dir, "work.json")); err != nil || string(got) != "synthetic rotated" {
		t.Fatalf("rollback credential mismatch: %v", err)
	}
	if info, err := os.Stat(filepath.Join(mag, "credentials")); err != nil || info.IsDir() {
		t.Fatalf("old MAG credential store is accessible: %v", err)
	}
}
