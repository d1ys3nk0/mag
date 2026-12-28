package chatgpt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/d1ys3nk0/mag/internal/secret"
)

func (c *Client) Login(ctx context.Context, method, source string) error {
	var env, file string
	switch method {
	case "env":
		env = source
	case "file":
		file = source
	case "web", "device":
		home, err := os.MkdirTemp("", "mag-codex-")
		if err != nil {
			return errors.New("create isolated Codex home")
		}
		defer os.RemoveAll(home)
		if err := codexLogin(ctx, home, method); err != nil {
			return err
		}
		file = filepath.Join(home, "auth.json")
	default:
		return errors.New("select a ChatGPT authentication method")
	}
	raw, err := secret.Read(env, file, maxRecordSize)
	if err != nil {
		return fmt.Errorf("read Codex auth document: %w", err)
	}
	state, err := parseAuth(raw)
	if err != nil {
		return err
	}
	if err := c.acquire(ctx); err != nil {
		return err
	}
	defer c.release()
	return c.publish(state)
}

func codexLogin(ctx context.Context, home, method string) error {
	executable, err := exec.LookPath("codex")
	if err != nil {
		return errors.New("install the official Codex CLI to use device or browser login")
	}
	args := []string{"login", "--config", `cli_auth_credentials_store="file"`}
	if method == "device" {
		args = append(args, "--device-auth")
	}
	command := exec.CommandContext(ctx, executable, args...)
	command.Env = append(loginEnvironment(os.Environ(), loginSecretNames(ctx)), "CODEX_HOME="+home)
	command.Dir = home
	command.Stdin, command.Stdout, command.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := command.Run(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("sign-in with Codex failed")
	}
	return nil
}

type loginSecretContextKey struct{}

// WithLoginSecretNames keeps configured MAG secrets out of the Codex login process.
func WithLoginSecretNames(ctx context.Context, names []string) context.Context {
	return context.WithValue(ctx, loginSecretContextKey{}, names)
}

func loginSecretNames(ctx context.Context) []string {
	names, _ := ctx.Value(loginSecretContextKey{}).([]string)
	return names
}

func loginEnvironment(env, secretNames []string) []string {
	blocked := make(map[string]bool, len(secretNames))
	for _, name := range secretNames {
		blocked[name] = true
	}
	var filtered []string
	for _, entry := range env {
		key, _, _ := strings.Cut(entry, "=")
		if blocked[key] {
			continue
		}
		switch key {
		case "HOME", "USER", "LOGNAME", "PATH", "SHELL", "TMPDIR", "TMP", "TEMP",
			"TERM", "COLORTERM", "LANG", "LC_ALL", "LC_CTYPE", "TZ", "DISPLAY", "WAYLAND_DISPLAY",
			"XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS", "BROWSER", "SSL_CERT_FILE", "SSL_CERT_DIR",
			"HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY", "NO_PROXY", "https_proxy", "http_proxy", "all_proxy", "no_proxy":
			filtered = append(filtered, entry)
		}
	}
	return filtered
}

func parseAuth(raw []byte) (credentials, error) {
	var record struct {
		Mode   string `json:"auth_mode"`
		Tokens *struct {
			AccessToken     string `json:"access_token"`
			RefreshToken    string `json:"refresh_token"`
			AccountID       string `json:"account_id"`
			IDToken         string `json:"id_token"`
			OAuthProvenance *struct {
				Issuer   string `json:"issuer"`
				ClientID string `json:"client_id"`
			} `json:"oauth_provenance"`
		} `json:"tokens"`
	}
	if json.Unmarshal(raw, &record) != nil {
		return credentials{}, errors.New("invalid Codex auth document")
	}
	if record.Tokens == nil || (record.Mode != "" && record.Mode != "chatgpt") {
		return credentials{}, errors.New("no managed ChatGPT subscription session in the Codex auth document")
	}
	tokens := record.Tokens
	if provenance := tokens.OAuthProvenance; provenance != nil &&
		(strings.TrimSuffix(provenance.Issuer, "/") != tokenIssuer || provenance.ClientID != codexClientID) {
		return credentials{}, errors.New("unsupported OAuth issuer or client in the Codex auth document")
	}
	state := credentials{AccessToken: tokens.AccessToken, RefreshToken: tokens.RefreshToken, AccountID: tokens.AccountID}
	claims, err := readClaims(state.AccessToken)
	if err != nil {
		return credentials{}, err
	}
	if state.AccountID == "" {
		state.AccountID = claims.Auth.AccountID
	}
	state.AccountEmail = claims.Email
	if id, err := readClaims(tokens.IDToken); err == nil {
		if id.Auth.FedRAMP {
			return credentials{}, errors.New("FedRAMP ChatGPT workspaces are unsupported")
		}
		if state.AccountID == "" {
			state.AccountID = id.Auth.AccountID
		}
		if state.AccountEmail == "" {
			state.AccountEmail = id.Email
		}
	}
	if _, err := validateCredentials(state); err != nil {
		return credentials{}, err
	}
	return state, nil
}
