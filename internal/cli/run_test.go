package cli

import (
	"io"
	"strings"
	"testing"

	"github.com/d1ys3nk0/stp/internal/config"
)

func TestRunRequiresConfiguredAPIKey(t *testing.T) {
	t.Setenv("SYNTHETIC_STP_TEST_KEY", "")
	cfg := &config.Config{Server: config.Server{Auth: config.Auth{Enabled: true, APIKeyEnv: "SYNTHETIC_STP_TEST_KEY"}}}
	err := runServer(t.Context(), nil, cfg, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "SYNTHETIC_STP_TEST_KEY") {
		t.Fatalf("missing API key accepted: %v", err)
	}
}
