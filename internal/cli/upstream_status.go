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
	catalogs := make(map[string][]string)
	for name, model := range upstream.Models {
		kind := model.Type
		if kind == "" {
			kind = "chat"
		}
		path := upstream.ModelCatalogs[kind]
		if path == "" {
			path = "models"
		}
		catalogs[path] = append(catalogs[path], name)
	}
	paths := make([]string, 0, len(catalogs))
	for path := range catalogs {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		if err := probeModelCatalog(ctx, base.JoinPath(path).String(), upstream, catalogs[path]); err != nil {
			return fmt.Errorf("model catalog %q: %w", path, err)
		}
	}
	return nil
}

func probeModelCatalog(ctx context.Context, catalogURL string, upstream config.Upstream, configured []string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, catalogURL, nil)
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
	for _, name := range configured {
		if !models[name] {
			return errors.New("upstream model list is missing configured models")
		}
	}
	return nil
}
