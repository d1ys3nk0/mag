package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestQuotaWindowOverrides(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.yaml")
	data := `subscriptions:
  a: {provider: chatgpt}
groups:
  default:
    subscriptions: [a]
    strategy: round-robin
    quota:
      defaults: {stop_new_sessions_percent: 12, reject_requests_percent: 4}
      windows:
        7d: {stop_new_sessions_percent: 20}
`
	if err := os.WriteFile(p, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	got := c.Groups["default"].Quota.ForWindow(7 * 24 * 60 * 60)
	if got.StopNew != 20 || got.Reject != 4 {
		t.Fatalf("got %+v", got)
	}
}
