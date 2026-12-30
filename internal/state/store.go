package state

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"
)

// Store holds the shared durable state. The schema is additive so compatible
// releases can use the database concurrently during a rolling upgrade.
type Store struct {
	DB       *sql.DB
	Postgres bool
	oauth    cipher.AEAD
}

func Open(root string) (*Store, error) {
	s := &Store{}
	if encoded, ok := os.LookupEnv("MAG_ENCRYPTION_KEY"); ok {
		key, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil || len(key) != 32 {
			return nil, errors.New("MAG_ENCRYPTION_KEY must be a base64-encoded 32-byte key")
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, err
		}
		s.oauth, err = cipher.NewGCMWithRandomNonce(block)
		if err != nil {
			return nil, err
		}
	}
	driver, dsn := "pgx", os.Getenv("MAG_DATABASE_URL")
	s.Postgres = dsn != ""
	if !s.Postgres {
		path, err := filepath.Abs(filepath.Join(root, "mag.db"))
		if err != nil {
			return nil, err
		}
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return nil, err
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return nil, err
		}
		if err := errors.Join(f.Chmod(0600), f.Close()); err != nil {
			return nil, err
		}
		uri := url.URL{Scheme: "file", Path: path, RawQuery: "_txlock=immediate&_pragma=busy_timeout(30000)"}
		driver, dsn = "sqlite", uri.String()
	} else {
		uri, err := url.Parse(dsn)
		if err != nil || (uri.Scheme != "postgres" && uri.Scheme != "postgresql") {
			return nil, errors.New("MAG_DATABASE_URL must be a PostgreSQL URL")
		}
	}
	var err error
	s.DB, err = sql.Open(driver, dsn)
	if err != nil {
		return nil, errors.New("open MAG database")
	}
	if s.Postgres {
		s.DB.SetMaxOpenConns(32)
	} else {
		s.DB.SetMaxOpenConns(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := s.DB.PingContext(ctx); err != nil {
		s.Close()
		return nil, errors.New("connect to MAG database")
	}
	if err := s.bootstrap(ctx,
		`CREATE TABLE IF NOT EXISTS mag_state (namespace TEXT NOT NULL, item_key TEXT NOT NULL, data BYTEA NOT NULL, PRIMARY KEY (namespace,item_key))`,
	); err != nil {
		s.Close()
		return nil, fmt.Errorf("initialize MAG database: %w", err)
	}
	if err := s.checkEncryption(ctx); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.DB.Close() }

// Init applies one immutable additive migration. Check the marker before
// taking any DDL locks, and again under the schema lock for concurrent starts.
func (s *Store) Init(ctx context.Context, migration string, statements ...string) error {
	const applied = `SELECT EXISTS (SELECT 1 FROM mag_state WHERE namespace='' AND item_key=?)`
	var done bool
	if err := s.DB.QueryRowContext(ctx, Bind(s.Postgres, applied), migration).Scan(&done); err != nil || done {
		return err
	}
	return s.schemaTransaction(ctx, func(tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, Bind(s.Postgres, applied), migration).Scan(&done); err != nil || done {
			return err
		}
		for _, statement := range statements {
			if _, err := tx.ExecContext(ctx, statement); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, Bind(s.Postgres, `INSERT INTO mag_state(namespace,item_key,data) VALUES('',?,?)`), migration, []byte{1})
		return err
	})
}

func (s *Store) bootstrap(ctx context.Context, statement string) error {
	query := `SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type='table' AND name='mag_state')`
	if s.Postgres {
		query = `SELECT to_regclass('mag_state') IS NOT NULL`
	}
	var exists bool
	if err := s.DB.QueryRowContext(ctx, query).Scan(&exists); err != nil || exists {
		return err
	}
	return s.schemaTransaction(ctx, func(tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, query).Scan(&exists); err != nil || exists {
			return err
		}
		_, err := tx.ExecContext(ctx, statement)
		return err
	})
}

func (s *Store) schemaTransaction(ctx context.Context, apply func(*sql.Tx) error) error {
	var options *sql.TxOptions
	if s.Postgres {
		options = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	tx, err := s.DB.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if s.Postgres {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(5062983,1)`); err != nil {
			return err
		}
	}
	if err := apply(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Bind translates portable SQL placeholders in fixed application queries.
// Queries passed here must use '?' only for placeholders.
func Bind(postgres bool, query string) string {
	if !postgres {
		return query
	}
	var out strings.Builder
	n := 0
	for _, c := range query {
		if c == '?' {
			n++
			fmt.Fprintf(&out, "$%d", n)
		} else {
			out.WriteRune(c)
		}
	}
	return out.String()
}

const selectItem = `SELECT data FROM mag_state WHERE namespace=? AND item_key=?`

func (s *Store) Get(ctx context.Context, namespace, key string) ([]byte, error) {
	if namespace == "" {
		return nil, errors.New("reserved state namespace")
	}
	var data []byte
	err := s.DB.QueryRowContext(ctx, Bind(s.Postgres, selectItem), namespace, key).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return s.decode(namespace, key, data)
}

// Update invokes fn once while holding the transaction's exclusive lock, even
// when the key is absent. A nil result deletes the value.
func (s *Store) Update(ctx context.Context, namespace, key string, fn func([]byte) ([]byte, error)) error {
	if namespace == "" {
		return errors.New("reserved state namespace")
	}
	return s.update(ctx, namespace, key, fn)
}

func (s *Store) update(ctx context.Context, namespace, key string, fn func([]byte) ([]byte, error)) error {
	var options *sql.TxOptions
	if s.Postgres {
		// Read after acquiring the lock using a fresh statement snapshot.
		options = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	tx, err := s.DB.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if s.Postgres {
		digest := sha256.Sum256(itemIdentity(namespace, key))
		lock := int64(binary.BigEndian.Uint64(digest[:8]))
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, lock); err != nil {
			return err
		}
	}
	var data []byte
	err = tx.QueryRowContext(ctx, Bind(s.Postgres, selectItem), namespace, key).Scan(&data)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	old, err := s.decode(namespace, key, data)
	if err != nil {
		return err
	}
	next, err := fn(old)
	if err != nil {
		return err
	}
	if next == nil {
		_, err = tx.ExecContext(ctx, Bind(s.Postgres, `DELETE FROM mag_state WHERE namespace=? AND item_key=?`), namespace, key)
	} else {
		if namespace == "oauth" && s.oauth != nil {
			next = s.oauth.Seal(nil, nil, next, itemIdentity(namespace, key))
		}
		_, err = tx.ExecContext(ctx, Bind(s.Postgres, `INSERT INTO mag_state(namespace,item_key,data) VALUES(?,?,?)
			ON CONFLICT(namespace,item_key) DO UPDATE SET data=excluded.data`), namespace, key, next)
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func itemIdentity(namespace, key string) []byte {
	return fmt.Appendf(nil, "%d:%s%s", len(namespace), namespace, key)
}

func (s *Store) decode(namespace, key string, data []byte) ([]byte, error) {
	if namespace != "oauth" || s.oauth == nil || data == nil {
		return data, nil
	}
	plain, err := s.oauth.Open(nil, nil, data, itemIdentity(namespace, key))
	if err != nil {
		return nil, errors.New("decrypt OAuth state")
	}
	return plain, nil
}

func (s *Store) checkEncryption(ctx context.Context) error {
	const marker = "mag-oauth-encryption-v1"
	return s.update(ctx, "", "oauth-encryption", func(data []byte) ([]byte, error) {
		if data == nil {
			if s.oauth == nil {
				return []byte{0}, nil
			}
			return append([]byte{1}, s.oauth.Seal(nil, nil, []byte(marker), nil)...), nil
		}
		if len(data) == 1 && data[0] == 0 && s.oauth == nil {
			return data, nil
		}
		if len(data) > 1 && data[0] == 1 && s.oauth != nil {
			plain, err := s.oauth.Open(nil, nil, data[1:], nil)
			if err == nil && string(plain) == marker {
				return data, nil
			}
		}
		return nil, errors.New("MAG_ENCRYPTION_KEY does not match the database OAuth encryption configuration")
	})
}
