// Package secret resolves sensitive configuration without exposing values in errors.
package secret

import (
	"bytes"
	"errors"
	"io"
	"os"
	"regexp"
	"strings"
	"syscall"
)

var envName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Validate checks references offline. Callers decide whether a source is mandatory.
func Validate(env, file string) error {
	switch {
	case env != "" && file != "":
		return errors.New("choose either an environment variable or a file")
	case env != "" && !envName.MatchString(env):
		return errors.New("invalid environment variable name")
	case file != "" && (strings.TrimSpace(file) == "" || strings.ContainsRune(file, 0)):
		return errors.New("invalid secret file path")
	default:
		return nil
	}
}

// Read returns the unmodified secret with the same size limit for either source.
func Read(env, file string, maxBytes int64) ([]byte, error) {
	if err := Validate(env, file); err != nil {
		return nil, err
	}
	switch {
	case env != "":
		value, ok := os.LookupEnv(env)
		if !ok {
			return nil, errors.New("secret environment variable is unset")
		}
		if int64(len(value)) > maxBytes {
			return nil, errors.New("secret exceeds size limit")
		}
		if strings.TrimSpace(value) == "" {
			return nil, errors.New("secret is empty")
		}
		return []byte(value), nil
	case file != "":
		return readFile(file, maxBytes)
	default:
		return nil, errors.New("secret source is required")
	}
}

func readFile(path string, maxBytes int64) ([]byte, error) {
	// A misconfigured FIFO must fail before the server blocks during startup.
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, errors.New("cannot open secret file")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("secret file must be a regular file")
	}
	if info.Size() > maxBytes {
		return nil, errors.New("secret exceeds size limit")
	}
	data, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return nil, errors.New("cannot read secret file")
	}
	if int64(len(data)) > maxBytes {
		return nil, errors.New("secret exceeds size limit")
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, errors.New("secret is empty")
	}
	return data, nil
}

// Token reads a bearer token. Surrounding whitespace is allowed for mounted files.
func Token(env, file string) (string, error) {
	raw, err := Read(env, file, 64<<10)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(raw))
	for _, ch := range token {
		if ch < '!' || ch > '~' {
			return "", errors.New("bearer token must contain only printable ASCII without whitespace")
		}
	}
	return token, nil
}
