package metrics

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/d1ys3nk0/mag/internal/provider"
)

type Collection struct {
	mu        sync.RWMutex
	snapshots map[string]snapshot
}

type snapshot struct {
	samples     []provider.UsageSample
	duration    time.Duration
	lastSuccess time.Time
	errors      map[string]uint64
	success     bool
}

type StatusReader interface {
	Status(context.Context) (provider.Status, error)
}

func StartCollection(ctx context.Context, interval time.Duration, sources map[string]StatusReader, initial map[string]provider.UsageReading) (*Collection, func()) {
	c := &Collection{snapshots: make(map[string]snapshot, len(sources))}
	for alias := range sources {
		state := snapshot{errors: make(map[string]uint64)}
		if reading, ok := initial[alias]; ok {
			state.update(reading)
		}
		c.snapshots[alias] = state
	}
	var workers sync.WaitGroup
	ctx, cancel := context.WithCancel(ctx)
	for alias, source := range sources {
		workers.Go(func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			if _, seeded := initial[alias]; !seeded {
				c.collect(ctx, alias, source)
			}
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					c.collect(ctx, alias, source)
				}
			}
		})
	}
	return c, func() { cancel(); workers.Wait() }
}

func (c *Collection) collect(ctx context.Context, alias string, source StatusReader) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	status, err := source.Status(ctx)
	if err == nil {
		err = status.UsageErr
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	state := c.snapshots[alias]
	state.update(provider.UsageReading{Samples: status.Usage, Error: err, Finished: time.Now(), Duration: time.Since(start)})
	c.snapshots[alias] = state
}

func (state *snapshot) update(reading provider.UsageReading) {
	state.duration = reading.Duration
	state.success = reading.Error == nil && len(reading.Samples) != 0
	if state.success {
		state.samples, state.lastSuccess = reading.Samples, reading.Finished
	} else {
		state.errors[provider.UsageErrorReason(reading.Error)]++
	}
}

func Handler(store *Store, collection *Collection, authorize func(*http.Request) bool, additional func(io.Writer)) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		if !authorize(r) {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		if additional != nil {
			additional(w)
		}
		store.write(w)
		collection.write(w)
	})
	return mux
}

func (c *Collection) write(w http.ResponseWriter) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	fmt.Fprintln(w, "# TYPE chatgpt_usage_scrape_errors_total counter")
	for alias, state := range c.snapshots {
		labels := map[string]string{"subscription": alias}
		success := "0"
		if state.success {
			success = "1"
		}
		sample(w, "chatgpt_usage_scrape_success", success, labels)
		if state.duration > 0 {
			sample(w, "chatgpt_usage_scrape_duration_seconds", strconv.FormatFloat(state.duration.Seconds(), 'g', -1, 64), labels)
		}
		if !state.lastSuccess.IsZero() {
			sample(w, "chatgpt_usage_last_success_timestamp_seconds", strconv.FormatInt(state.lastSuccess.Unix(), 10), labels)
		}
		for _, reason := range []string{"auth", "throttled", "upstream", "invalid", "timeout", "network", "file"} {
			labels["reason"] = reason
			sample(w, "chatgpt_usage_scrape_errors_total", strconv.FormatUint(state.errors[reason], 10), labels)
		}
		for _, item := range state.samples {
			metricLabels := map[string]string{"subscription": alias}
			for k, v := range item.Labels {
				metricLabels[k] = v
			}
			sample(w, "chatgpt_"+item.Name, strconv.FormatFloat(item.Value, 'g', -1, 64), metricLabels)
		}
	}
}
