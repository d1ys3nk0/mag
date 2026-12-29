package proxy

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

type quotaStreamSource struct{ count int }

func (*quotaStreamSource) Target(string, string) (*url.URL, int) { return nil, 0 }
func (*quotaStreamSource) Authorization(context.Context) (http.Header, uint64, error) {
	return nil, 0, nil
}
func (*quotaStreamSource) Invalidate(uint64)         {}
func (s *quotaStreamSource) QuotaRejected(time.Time) { s.count++ }

func TestObserveQuotaSSEPassesThrough(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		count      int
	}{
		{"quota", ": hello\r\ndata: {\"type\":\"response.failed\",\r\ndata: \"response\":{\"error\":{\"code\":\"usage_limit_reached\"}}}\r\n\r\n", 1},
		{"other", "data: {\"type\":\"error\",\"error\":{\"code\":\"invalid_request\"}}\n\n", 0},
		{"ordinary text", "data: {\"type\":\"response.output_text.delta\",\"delta\":\"usage_limit_reached\"}\n\n", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &quotaStreamSource{}
			resp := &http.Response{Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(tc.body))}
			body := observeBody(resp, nil, nil)
			observeQuota(body, source)
			var out strings.Builder
			b := make([]byte, 3)
			for {
				n, err := body.Read(b)
				out.Write(b[:n])
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if out.String() != tc.body || source.count != tc.count {
				t.Fatalf("got %q, notifications %d", out.String(), source.count)
			}
		})
	}
}
