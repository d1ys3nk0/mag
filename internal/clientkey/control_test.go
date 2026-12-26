package clientkey_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/d1ys3nk0/mag/internal/clientkey"
)

func TestControlListsCurrentRegistry(t *testing.T) {
	root := filepath.Join(t.TempDir(), strings.Repeat("long", 30))
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	serverRegistry := clientkey.Open(root)
	operator := clientkey.Open(root)
	if _, handled, err := operator.ListLive(); handled || err != nil {
		t.Fatalf("stopped registry reported a live service: %v", err)
	}
	server, err := serverRegistry.StartControl()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	if duplicate, err := operator.StartControl(); err == nil {
		_ = duplicate.Close()
		t.Fatal("two services acquired the same control endpoint")
	}
	assertLive := func(wantID string) {
		t.Helper()
		keys, handled, err := operator.ListLive()
		if !handled || err != nil {
			t.Fatalf("list did not succeed through the control endpoint: %v", err)
		}
		if wantID == "" && len(keys) != 0 || wantID != "" && (len(keys) != 1 || keys[0].ID != wantID) {
			t.Fatal("running service returned stale metadata")
		}
	}
	assertLive("")
	key, _, err := operator.Create("Service", []string{"employees"})
	if err != nil {
		t.Fatal(err)
	}
	assertLive(key.ID)
	if err := operator.Revoke(key.ID); err != nil {
		t.Fatal(err)
	}
	assertLive("")
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if _, handled, err := operator.ListLive(); handled || err != nil {
		t.Fatalf("closed service remained reachable: %v", err)
	}
	next, err := serverRegistry.StartControl()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = next.Close() })
	assertLive("")
}
