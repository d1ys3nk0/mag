package chatgpt

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func (c *Client) Login(ctx context.Context, method, file string) error {
	switch method {
	case "file":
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
	state, err := importFile(file)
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
	command.Env = append(loginEnvironment(os.Environ()), "CODEX_HOME="+home)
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

func loginEnvironment(env []string) []string {
	var filtered []string
	for _, entry := range env {
		key, _, _ := strings.Cut(entry, "=")
		switch {
		case strings.HasPrefix(key, "CODEX_"):
		case strings.HasPrefix(key, "OPENAI_"):
		case key == "MAG_API_KEY":
		case key == "RUST_LOG":
		default:
			filtered = append(filtered, entry)
		}
	}
	return filtered
}

func importFile(path string) (credentials, error) {
	file, err := os.Open(path)
	if err != nil {
		return credentials{}, errors.New("cannot open the specified Codex auth file")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return credentials{}, errors.New("expected a regular file for Codex auth import")
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxRecordSize+1))
	if err != nil || len(raw) > maxRecordSize {
		return credentials{}, errors.New("cannot read the specified Codex auth file")
	}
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
		return credentials{}, errors.New("no managed ChatGPT subscription session in the Codex auth file")
	}
	tokens := record.Tokens
	if provenance := tokens.OAuthProvenance; provenance != nil &&
		(strings.TrimSuffix(provenance.Issuer, "/") != tokenIssuer || provenance.ClientID != codexClientID) {
		return credentials{}, errors.New("unsupported OAuth issuer or client in the Codex auth file")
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
