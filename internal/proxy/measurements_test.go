package proxy_test

import (
	"reflect"
	"testing"

	"github.com/d1ys3nk0/mag/internal/metrics"
	"github.com/d1ys3nk0/mag/internal/proxy"
)

func TestUsageMeasurementTokenAccounting(t *testing.T) {
	for _, tc := range []struct {
		name, operation string
		tokens          map[string]uint64
		want            map[string]float64
	}{
		{"cache and reasoning", "responses", map[string]uint64{"input": 10, "output": 5, "total": 15, "cached_input": 7, "reasoning": 2}, map[string]float64{"input": 10, "input_uncached": 3, "output": 5, "total": 15, "total_uncached": 8, "cached_input": 7, "reasoning": 2}},
		{"zero", "responses", map[string]uint64{"input": 0, "output": 0, "cached_input": 0}, map[string]float64{"input": 0, "input_uncached": 0, "output": 0, "total": 0, "total_uncached": 0, "cached_input": 0}},
		{"total only", "responses", map[string]uint64{"total": 12}, map[string]float64{"total": 12, "total_uncached": 12}},
		{"derive output", "responses", map[string]uint64{"input": 8, "total": 12}, map[string]float64{"input": 8, "input_uncached": 8, "output": 4, "total": 12, "total_uncached": 12}},
		{"embeddings", "embeddings", map[string]uint64{"total": 12}, map[string]float64{"input": 12, "input_uncached": 12, "total": 12, "total_uncached": 12}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := proxy.UsageMeasurement(metrics.Event{Operation: tc.operation, Usage: tc.tokens, Unknown: []string{"reasoning"}})
			if !reflect.DeepEqual(got.Units, tc.want) || !reflect.DeepEqual(got.Gaps, []string{"reasoning"}) {
				t.Fatalf("measurement = %+v, want units %v and gap", got, tc.want)
			}
		})
	}
}
