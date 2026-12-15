package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	if got := percentile(nil, 50); got != 0 {
		t.Fatalf("expected 0 for empty slice, got %v", got)
	}
	if got := percentile([]time.Duration{7 * time.Millisecond}, 99); got != 7*time.Millisecond {
		t.Fatalf("expected 7ms for single element, got %v", got)
	}

	sorted := make([]time.Duration, 100)
	for i := range sorted {
		sorted[i] = time.Duration(i+1) * time.Millisecond
	}

	if got := percentile(sorted, 50); got != 50*time.Millisecond {
		t.Fatalf("expected p50 50ms, got %v", got)
	}
	if got := percentile(sorted, 95); got != 95*time.Millisecond {
		t.Fatalf("expected p95 95ms, got %v", got)
	}
	if got := percentile(sorted, 99); got != 99*time.Millisecond {
		t.Fatalf("expected p99 99ms, got %v", got)
	}
}

func TestStatsCollector_ConcurrentAndSummary(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	stats := newStatsCollector(start)
	stats.markChaosTriggered(start.Add(2 * time.Second))
	stats.markOrdersRestored(start.Add(6 * time.Second))

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := range 50 {
				ts := start.Add(time.Duration(j) * 100 * time.Millisecond)
				switch (worker + j) % 6 {
				case 0:
					stats.record("/api/v1/users/42", http.StatusOK, 5*time.Millisecond, nil, ts)
				case 1:
					stats.record("/api/v1/orders/42", http.StatusOK, 10*time.Millisecond, nil, start.Add(7*time.Second))
				case 2:
					stats.record("/api/v1/users/42", http.StatusTooManyRequests, 2*time.Millisecond, nil, ts)
				case 3:
					stats.record("/api/v1/orders/42", http.StatusServiceUnavailable, 3*time.Millisecond, nil, start.Add(2500*time.Millisecond))
				case 4:
					stats.record("/api/v1/orders", http.StatusRequestEntityTooLarge, 4*time.Millisecond, nil, ts)
				default:
					stats.record("/api/v1/orders/42", 0, time.Millisecond, errors.New("dial error"), ts)
				}
			}
		}(i)
	}
	wg.Wait()

	summary := stats.snapshot(10 * time.Second)
	if summary.Total != 400 {
		t.Fatalf("expected total 400, got %d", summary.Total)
	}
	if summary.TimeToFirst503 != 500*time.Millisecond {
		t.Fatalf("expected TimeToFirst503 500ms, got %v", summary.TimeToFirst503)
	}
	if summary.TimeToRecovery != time.Second {
		t.Fatalf("expected TimeToRecovery 1s, got %v", summary.TimeToRecovery)
	}

	rendered := formatSummary(simConfig{
		mode:      modeChaos,
		targetURL: "http://localhost:8080",
		workers:   8,
	}, summary)

	for _, want := range []string{
		"Total Requests:   400",
		"Trip (first 503):      500ms",
		"Recovery (first 200):  1s",
		"429 RateLimit:",
		"503 Breaker:",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("expected summary to contain %q\nfull:\n%s", want, rendered)
		}
	}
}

func TestRunSimulation_Modes(t *testing.T) {
	var ordersDown atomic.Bool
	var toggleCalls atomic.Int64

	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") == "invalid-chaos-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/api/v1/orders") && ordersDown.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer gateway.Close()

	chaosServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/chaos/toggle-orders-down" {
			toggleCalls.Add(1)
			for {
				cur := ordersDown.Load()
				if ordersDown.CompareAndSwap(cur, !cur) {
					break
				}
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer chaosServer.Close()

	for _, mode := range []string{modeSim, modeLoad, modeChaos} {
		t.Run(mode, func(t *testing.T) {
			var out bytes.Buffer
			summary, err := runSimulation(context.Background(), simConfig{
				mode:           mode,
				targetURL:      gateway.URL,
				ordersChaosURL: chaosServer.URL,
				duration:       150 * time.Millisecond,
				workers:        4,
				freeKey:        "dev-free-key",
				proKey:         "dev-pro-key",
				oversizedBytes: 128,
			}, &out)
			if err != nil {
				t.Fatalf("runSimulation(%s): %v", mode, err)
			}
			if summary.Total == 0 {
				t.Fatalf("expected non-zero requests in %s mode", mode)
			}
			if summary.StatusCounts[http.StatusOK] == 0 {
				t.Fatalf("expected 200 responses in %s mode", mode)
			}
		})
	}

	// Chaos mode must have toggled down and back up cleanly (2 calls, ordersDown == false).
	if toggleCalls.Load() != 2 {
		t.Fatalf("expected 2 chaos toggle calls (down + restore), got %d", toggleCalls.Load())
	}
	if ordersDown.Load() {
		t.Fatal("expected ordersDown to be restored to false after chaos simulation")
	}
}

