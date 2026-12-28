package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"time"

	"github.com/d1ys3nk0/mag/internal/config"
	"github.com/d1ys3nk0/mag/internal/secret"
)

type upstreamReport struct {
	Name     string   `json:"name"`
	Provider string   `json:"provider"`
	Ready    bool     `json:"ready"`
	Models   []string `json:"models"`
	Error    string   `json:"error,omitempty"`
}

func upstreamStatus(ctx context.Context, name string, upstream config.Upstream) upstreamReport {
	report := upstreamReport{
		Name:     name,
		Provider: upstream.Provider,
		Models:   make([]string, 0, len(upstream.Models)),
	}
	for model := range upstream.Models {
		report.Models = append(report.Models, model)
	}
	sort.Strings(report.Models)
	if err := probeUpstreamModels(ctx, upstream); err != nil {
		report.Error = err.Error()
	} else {
		report.Ready = true
	}
	return report
}

func probeUpstreamModels(ctx context.Context, upstream config.Upstream) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	base, err := url.Parse(upstream.BaseURL)
	if err != nil {
		return errors.New("invalid upstream model-list URL")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base.JoinPath("models").String(), nil)
	if err != nil {
		return errors.New("invalid upstream model-list URL")
	}
	if !upstream.Unauthenticated {
		token, err := secret.Token(upstream.APIKeyEnv, upstream.APIKeyFile)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	resp, err := client.Do(req)
	if err != nil {
		return errors.New("could not reach upstream model list")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("upstream model list returned HTTP %d", resp.StatusCode)
	}
	const limit = 1 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	var catalog struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err != nil || len(raw) > limit || json.Unmarshal(raw, &catalog) != nil || catalog.Data == nil {
		return errors.New("invalid upstream model list")
	}
	models := make(map[string]bool, len(catalog.Data))
	for _, item := range catalog.Data {
		models[item.ID] = true
	}
	for name := range upstream.Models {
		if !models[name] {
			return errors.New("upstream model list is missing configured models")
		}
	}
	return nil
}
