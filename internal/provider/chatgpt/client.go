// Package chatgpt implements the native Codex subscription integration.
package chatgpt

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/d1ys3nk0/stp/internal/provider"
)

const (
	tokenIssuer = "https://auth.openai.com"
	// Public client identifier from the Codex CLI OAuth registration.
	codexClientID = "app_EMoamEEZ73f0CkXaXp7hrann"
	usageEndpoint = "https://chatgpt.com/backend-api/wham/usage"
	maxRecordSize = 1 << 20
)

var errReauthenticate = errors.New("ChatGPT credentials were rejected; reauthenticate with stp auth")

type credentials struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	AccountID    string `json:"account_id"`
	AccountEmail string `json:"account_email,omitempty"`
	Revoked      bool   `json:"revoked,omitempty"`
}

type tokenClaims struct {
	Expires int64  `json:"exp"`
	Email   string `json:"email"`
	Auth    struct {
		AccountID string `json:"chatgpt_account_id"`
		FedRAMP   bool   `json:"chatgpt_account_is_fedramp"`
	} `json:"https://api.openai.com/auth"`
}

type Client struct {
	store    provider.Store
	http     *http.Client
	tokenURL string
	usageURL string

	// All mutable credential state is guarded by gate. The CLI separately
	// holds exclusive write authority for the profile across processes.
	gate         chan struct{}
	current      *credentials
	pending      *credentials
	generation   uint64
	forceRefresh bool
	retryAfter   time.Time
	retryError   error
}

var _ provider.Client = (*Client)(nil)

func New(store provider.Store) *Client {
	return &Client{
		store: store,
		http: &http.Client{Timeout: 45 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
		tokenURL: tokenIssuer + "/oauth/token",
		usageURL: usageEndpoint,
		gate:     make(chan struct{}, 1),
	}
}

func (c *Client) Target(method, path string) (*url.URL, int) {
	switch path {
	case "/v1/responses":
		if method != http.MethodPost && method != http.MethodGet {
			return nil, http.StatusMethodNotAllowed
		}
	case "/v1/responses/compact":
		if method != http.MethodPost {
			return nil, http.StatusMethodNotAllowed
		}
	case "/v1/models":
		if method != http.MethodGet {
			return nil, http.StatusMethodNotAllowed
		}
	default:
		return nil, http.StatusNotFound
	}
	return &url.URL{
		Scheme: "https", Host: "chatgpt.com",
		Path: "/backend-api/codex" + strings.TrimPrefix(path, "/v1"),
	}, 0
}

func (c *Client) acquire(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.gate <- struct{}{}:
		return nil
	}
}

func (c *Client) release() { <-c.gate }

func (c *Client) Authorization(ctx context.Context) (http.Header, uint64, error) {
	state, generation, err := c.authorize(ctx)
	if err != nil {
		return nil, 0, err
	}
	return authHeaders(state), generation, nil
}

func authHeaders(state credentials) http.Header {
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+state.AccessToken)
	headers.Set("ChatGPT-Account-ID", state.AccountID)
	return headers
}

func (c *Client) authorize(ctx context.Context) (credentials, uint64, error) {
	if err := c.acquire(ctx); err != nil {
		return credentials{}, 0, err
	}
	defer c.release()
	if err := c.ensureCurrent(ctx); err != nil {
		return credentials{}, 0, err
	}
	if err := ctx.Err(); err != nil {
		return credentials{}, 0, err
	}
	return *c.current, c.generation, nil
}

func (c *Client) ensureCurrent(ctx context.Context) error {
	if c.current == nil {
		raw, err := c.store.Load()
		if errors.Is(err, os.ErrNotExist) {
			return errors.New("profile has no ChatGPT credentials; use stp auth")
		}
		if err != nil {
			return fmt.Errorf("load ChatGPT credentials: %w", err)
		}
		state, err := decodeStored(raw)
		if err != nil {
			return err
		}
		c.current = &state
		c.generation++
	}
	if c.pending != nil {
		if err := c.publish(*c.pending); err != nil {
			return err
		}
	}
	if c.current.Revoked {
		return errReauthenticate
	}
	claims, err := readClaims(c.current.AccessToken)
	if err != nil {
		return err
	}
	if !c.forceRefresh && time.Until(time.Unix(claims.Expires, 0)) > time.Minute {
		return nil
	}
	if time.Now().Before(c.retryAfter) {
		return c.retryError
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	// Once the token exchange starts, finish reading and saving a rotation
	// even when the inference request that prompted it is canceled.
	next, err := c.refresh(context.WithoutCancel(ctx), *c.current)
	if errors.Is(err, errReauthenticate) {
		// Record permanent grant errors so a restart never retries a revoked token.
		c.pending = &credentials{Revoked: true}
		if saveErr := c.publish(*c.pending); saveErr != nil {
			return saveErr
		}
		return err
	}
	if err != nil {
		c.retryAfter = time.Now().Add(5 * time.Second)
		c.retryError = err
		return err
	}
	c.pending = &next
	return c.publish(next)
}

// publish persists a rotation before exposing the new token to callers.
func (c *Client) publish(next credentials) error {
	raw, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if err := c.store.Save(raw); err != nil {
		return fmt.Errorf("save ChatGPT credentials: %w", err)
	}
	c.current = &next
	c.pending = nil
	c.generation++
	c.forceRefresh = false
	c.retryAfter = time.Time{}
	c.retryError = nil
	return nil
}

func (c *Client) Invalidate(generation uint64) {
	_ = c.acquire(context.Background())
	defer c.release()
	if c.generation == generation {
		c.forceRefresh = true
	}
}

func decodeStored(raw []byte) (credentials, error) {
	var state credentials
	if len(raw) > maxRecordSize || json.Unmarshal(raw, &state) != nil {
		return credentials{}, errors.New("invalid stored ChatGPT credentials")
	}
	if !state.Revoked {
		if _, err := validateCredentials(state); err != nil {
			return credentials{}, err
		}
	}
	return state, nil
}

func validateCredentials(state credentials) (tokenClaims, error) {
	claims, err := readClaims(state.AccessToken)
	if err != nil {
		return claims, err
	}
	if !validHeaderToken(state.AccountID) || state.RefreshToken == "" {
		return claims, errors.New("ChatGPT credentials are missing a valid account ID or refresh token")
	}
	if claims.Auth.FedRAMP {
		return claims, errors.New("FedRAMP ChatGPT workspaces are unsupported")
	}
	if claims.Auth.AccountID != "" && claims.Auth.AccountID != state.AccountID {
		return claims, errors.New("ChatGPT access token does not match the profile account")
	}
	return claims, nil
}

func validHeaderToken(value string) bool {
	return value != "" && strings.IndexFunc(value, func(r rune) bool { return r <= ' ' || r >= 127 }) == -1
}

func readClaims(token string) (tokenClaims, error) {
	var claims tokenClaims
	if !validHeaderToken(token) {
		return claims, errors.New("invalid ChatGPT access token")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] == "" || parts[2] == "" {
		return claims, errors.New("invalid ChatGPT access token format")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || json.Unmarshal(payload, &claims) != nil || claims.Expires <= 0 {
		return claims, errors.New("invalid ChatGPT access token claims")
	}
	// Local parsing supplies expiry and display hints. Only OpenAI validates
	// the credentials. Claims never control network destinations.
	return claims, nil
}

func (c *Client) refresh(ctx context.Context, state credentials) (credentials, error) {
	raw, err := json.Marshal(struct {
		ClientID     string `json:"client_id"`
		GrantType    string `json:"grant_type"`
		RefreshToken string `json:"refresh_token"`
	}{codexClientID, "refresh_token", state.RefreshToken})
	if err != nil {
		return state, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.tokenURL, bytes.NewReader(raw))
	if err != nil {
		return state, errors.New("create ChatGPT refresh request")
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return state, ctx.Err()
		}
		return state, errors.New("ChatGPT refresh endpoint is unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		if response.StatusCode == http.StatusUnauthorized || isPermanentGrantError(response.Body) {
			return state, errReauthenticate
		}
		return state, fmt.Errorf("ChatGPT token refresh failed (HTTP %d)", response.StatusCode)
	}
	var rotation struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	if err := decodeResponse(response.Body, &rotation); err != nil || rotation.AccessToken == "" {
		return state, errors.New("ChatGPT refresh returned invalid credentials")
	}
	state.AccessToken = rotation.AccessToken
	if rotation.RefreshToken != "" {
		state.RefreshToken = rotation.RefreshToken
	}
	claims, err := validateCredentials(state)
	if err != nil || time.Until(time.Unix(claims.Expires, 0)) <= time.Minute {
		return state, errors.New("ChatGPT refresh returned an invalid, expired or mismatched access token")
	}
	if claims.Email != "" {
		state.AccountEmail = claims.Email
	}
	return state, nil
}

func isPermanentGrantError(body io.Reader) bool {
	var rejection struct {
		Error json.RawMessage `json:"error"`
	}
	if decodeResponse(body, &rejection) != nil {
		return false
	}
	var code string
	if json.Unmarshal(rejection.Error, &code) != nil {
		var detail struct {
			Code string `json:"code"`
		}
		if json.Unmarshal(rejection.Error, &detail) != nil {
			return false
		}
		code = detail.Code
	}
	switch strings.ToLower(code) {
	case "invalid_grant", "refresh_token_expired", "refresh_token_reused", "refresh_token_invalidated":
		return true
	default:
		return false
	}
}
