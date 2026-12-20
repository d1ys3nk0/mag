package profile_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/d1ys3nk0/stp/internal/profile"
)

func TestProfileLifecycle(t *testing.T) {
	t.Setenv("STP_HOME", t.TempDir())
	t.Setenv("STP_CREDENTIAL_STORE", "file")
	m, err := profile.Open()
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Add("main", "chatgpt"); err != nil {
		t.Fatal(err)
	}
	if err := m.Add("main", "chatgpt"); err == nil {
		t.Fatal("duplicate accepted")
	}
	p, err := m.Acquire("main")
	if err != nil {
		t.Fatal(err)
	}
	if p.Provider != "chatgpt" {
		t.Fatalf("provider %q", p.Provider)
	}
	if _, err := p.Load(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing credentials: %v", err)
	}
	if err := p.Save([]byte("synthetic credential")); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Acquire("main"); !errors.Is(err, profile.ErrBusy) {
		t.Fatalf("concurrent acquisition: %v", err)
	}
	if err := m.Delete("main"); !errors.Is(err, profile.ErrBusy) {
		t.Fatalf("delete while active: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	profiles, err := m.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(profiles) != 1 || profiles[0].Name != "main" || !profiles[0].Authenticated {
		t.Fatalf("profiles: %+v", profiles)
	}
	r, err := m.Read("main")
	if err != nil {
		t.Fatal(err)
	}
	data, err := r.Load()
	if err != nil || string(data) != "synthetic credential" {
		t.Fatalf("load: %q %v", data, err)
	}
	if err := r.Save([]byte("replace")); err == nil {
		t.Fatal("read-only save accepted")
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := m.Delete("main"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Read("main"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deleted profile: %v", err)
	}
}

func TestInvalidProfileNames(t *testing.T) {
	t.Setenv("STP_HOME", t.TempDir())
	m, err := profile.Open()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", ".", "..", "a/b", "a\\b", "-x", " spaces"} {
		if err := m.Add(name, "chatgpt"); err == nil {
			t.Errorf("accepted %q", name)
		}
	}
}

func TestCredentialFilesArePrivate(t *testing.T) {
	root := t.TempDir()
	t.Setenv("STP_HOME", root)
	t.Setenv("STP_CREDENTIAL_STORE", "file")
	m, err := profile.Open()
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Add("main", "chatgpt"); err != nil {
		t.Fatal(err)
	}
	p, err := m.Acquire("main")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.Save([]byte("synthetic")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"main.json", "main.backend"} {
		info, err := os.Stat(filepath.Join(root, "credentials", name))
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0600 {
			t.Errorf("%s permissions %o", name, info.Mode().Perm())
		}
	}
}

func TestProfileNamesAreCaseSensitive(t *testing.T) {
	t.Setenv("STP_HOME", t.TempDir())
	t.Setenv("STP_CREDENTIAL_STORE", "file")
	m, err := profile.Open()
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Add("main", "chatgpt"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Read("Main"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("case mismatch: %v", err)
	}
}
