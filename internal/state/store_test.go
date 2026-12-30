package state_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/d1ys3nk0/mag/internal/state"
)

func TestConcurrentUpdate(t *testing.T) {
	for _, backend := range []string{"SQLite", "PostgreSQL"} {
		t.Run(backend, func(t *testing.T) {
			dsn := ""
			if backend == "PostgreSQL" {
				dsn = os.Getenv("MAG_TEST_DATABASE_URL")
				if dsn == "" {
					t.Skip("set MAG_TEST_DATABASE_URL to use a disposable PostgreSQL database")
				}
			}
			t.Setenv("MAG_DATABASE_URL", dsn)
			root := t.TempDir()
			key := root
			stores := make([]*state.Store, 2)
			for i := range stores {
				store, err := state.Open(root)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { store.Close() })
				stores[i] = store
			}
			ctx := t.Context()
			t.Cleanup(func() { stores[0].Update(ctx, "test", key, func([]byte) ([]byte, error) { return nil, nil }) })
			const increments = 64
			var workers sync.WaitGroup
			for i := range increments {
				workers.Go(func() {
					err := stores[i%len(stores)].Update(ctx, "test", key, func(raw []byte) ([]byte, error) {
						n := 0
						if raw != nil {
							var err error
							n, err = strconv.Atoi(string(raw))
							if err != nil {
								return nil, err
							}
						}
						return strconv.AppendInt(nil, int64(n+1), 10), nil
					})
					if err != nil {
						t.Error(err)
					}
				})
			}
			workers.Wait()
			result, err := stores[0].Get(ctx, "test", key)
			if err != nil || string(result) != "64" {
				t.Fatalf("counter = %q, err = %v", result, err)
			}
		})
	}
}

func TestOAuthEncryption(t *testing.T) {
	t.Setenv("MAG_DATABASE_URL", "")
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))
	t.Setenv("MAG_ENCRYPTION_KEY", key)
	dir := t.TempDir()
	s, err := state.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	const token = "synthetic-oauth-token"
	if err := s.Update(ctx, "oauth", "account", func([]byte) ([]byte, error) { return []byte(token), nil }); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	if err := s.DB.QueryRowContext(ctx, `SELECT data FROM mag_state WHERE namespace='oauth'`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(token)) {
		t.Fatal("stored plaintext OAuth data")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	other := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 32))
	t.Setenv("MAG_ENCRYPTION_KEY", other)
	if s, err := state.Open(dir); err == nil {
		s.Close()
		t.Fatal("wrong encryption key accepted")
	}
	t.Setenv("MAG_ENCRYPTION_KEY", key)
	s, err = state.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	v, err := s.Get(ctx, "oauth", "account")
	if err != nil || string(v) != token {
		t.Fatalf("could not read OAuth state after restart: %v", err)
	}
}

func TestInitializedSchemaSkipsDDLOnRestart(t *testing.T) {
	dsn := os.Getenv("MAG_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set MAG_TEST_DATABASE_URL to use a disposable PostgreSQL database")
	}
	t.Setenv("MAG_DATABASE_URL", dsn)
	dir := t.TempDir()
	serving, err := state.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer serving.Close()
	ctx := t.Context()
	migration := "test-schema-" + dir
	const create = `CREATE TABLE IF NOT EXISTS mag_test_live_schema (id BIGINT PRIMARY KEY, title TEXT NOT NULL)`
	const index = `CREATE INDEX IF NOT EXISTS mag_test_live_schema_title ON mag_test_live_schema(title)`
	if err := serving.Init(ctx, migration, create, index); err != nil {
		t.Fatal(err)
	}
	tx, err := serving.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO mag_test_live_schema VALUES(1,'in-flight')`); err != nil {
		t.Fatal(err)
	}
	replacement, err := state.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	start, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := replacement.Init(start, migration, create, index); err != nil {
		t.Fatalf("replacement blocked by live table writes: %v", err)
	}
}
