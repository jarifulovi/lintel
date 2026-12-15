package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	modeSim  = "sim"
	modeLoad = "load"
	modeChaos = "chaos"

	maxLatencySamples = 200_000
)

type simConfig struct {
	mode           string
	targetURL      string
	ordersChaosURL string
	duration       time.Duration
	workers        int
	freeKey        string
	proKey         string
	oversizedBytes int
}

type simSummary struct {
	Elapsed         time.Duration
	Total           int64
	ThroughputRPS   float64
	StatusCounts    map[int]int64
	OtherCount      int64
	TransportErrors int64
	P50             time.Duration
	P95             time.Duration
	P99             time.Duration
	ChaosTriggered  bool
	OrdersRestored  bool
	TimeToFirst503  time.Duration
	TimeToRecovery  time.Duration
}

type statsCollector struct {
	mu                sync.Mutex
	startedAt         time.Time
	total             int64
	statusCounts      map[int]int64
	transportErrors   int64
	latencies         []time.Duration
	chaosTriggeredAt  time.Time
	first503At        time.Time
	ordersRestoredAt  time.Time
	firstRecovered200At time.Time
}

func newStatsCollector(start time.Time) *statsCollector {
	return &statsCollector{
		startedAt:    start,
		statusCounts: make(map[int]int64),
		latencies:    make([]time.Duration, 0, 1024),
	}
}

func (s *statsCollector) markChaosTriggered(at time.Time) {
	s.mu.Lock()
	s.chaosTriggeredAt = at
	s.mu.Unlock()
}

func (s *statsCollector) markOrdersRestored(at time.Time) {
	s.mu.Lock()
	s.ordersRestoredAt = at
	s.mu.Unlock()
}

func (s *statsCollector) record(path string, status int, latency time.Duration, err error, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.total++
	if len(s.latencies) < maxLatencySamples {
		s.latencies = append(s.latencies, latency)
	}

	if err != nil {
		s.transportErrors++
		return
	}

	s.statusCounts[status]++

	if !s.chaosTriggeredAt.IsZero() && s.first503At.IsZero() && status == http.StatusServiceUnavailable {
		s.first503At = now
	}
	if !s.ordersRestoredAt.IsZero() && s.firstRecovered200At.IsZero() &&
		status == http.StatusOK && strings.HasPrefix(path, "/api/v1/orders") {
		s.firstRecovered200At = now
	}
}

func (s *statsCollector) snapshot(elapsed time.Duration) simSummary {
	s.mu.Lock()
	defer s.mu.Unlock()

	countsCopy := make(map[int]int64, len(s.statusCounts))
	var other int64
	for code, count := range s.statusCounts {
		countsCopy[code] = count
		switch code {
		case http.StatusOK,
			http.StatusUnauthorized,
			http.StatusRequestEntityTooLarge,
			http.StatusTooManyRequests,
			http.StatusInternalServerError,
			http.StatusBadGateway,
			http.StatusServiceUnavailable,
			http.StatusGatewayTimeout:
		default:
			other += count
		}
	}

	sortedLatencies := slices.Clone(s.latencies)
	slices.Sort(sortedLatencies)

	rps := 0.0
	if elapsed > 0 {
		rps = float64(s.total) / elapsed.Seconds()
	}

	summary := simSummary{
		Elapsed:         elapsed,
		Total:           s.total,
		ThroughputRPS:   rps,
		StatusCounts:    countsCopy,
		OtherCount:      other,
		TransportErrors: s.transportErrors,
		P50:             percentile(sortedLatencies, 50),
		P95:             percentile(sortedLatencies, 95),
		P99:             percentile(sortedLatencies, 99),
		ChaosTriggered:  !s.chaosTriggeredAt.IsZero(),
		OrdersRestored:  !s.ordersRestoredAt.IsZero(),
	}

	if !s.chaosTriggeredAt.IsZero() && !s.first503At.IsZero() {
		summary.TimeToFirst503 = s.first503At.Sub(s.chaosTriggeredAt)
	}
	if !s.ordersRestoredAt.IsZero() && !s.firstRecovered200At.IsZero() {
		summary.TimeToRecovery = s.firstRecovered200At.Sub(s.ordersRestoredAt)
	}

	return summary
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 100 {
		return sorted[len(sorted)-1]
	}

	idx := int(math.Ceil((p/100.0)*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func formatSummary(cfg simConfig, s simSummary) string {
	var b strings.Builder
	b.WriteString("\n=== Lintel Simulator Summary ===\n")
	fmt.Fprintf(&b, "Mode:             %s\n", cfg.mode)
	fmt.Fprintf(&b, "Target:           %s\n", cfg.targetURL)
	fmt.Fprintf(&b, "Workers:          %d\n", cfg.workers)
	fmt.Fprintf(&b, "Elapsed:          %s\n", s.Elapsed.Round(time.Millisecond))
	fmt.Fprintf(&b, "Total Requests:   %d (%.1f req/s)\n", s.Total, s.ThroughputRPS)
	b.WriteString("\nStatus Breakdown:\n")
	fmt.Fprintf(&b, "  200 OK:         %d\n", s.StatusCounts[http.StatusOK])
	fmt.Fprintf(&b, "  401 Unauth:     %d\n", s.StatusCounts[http.StatusUnauthorized])
	fmt.Fprintf(&b, "  413 Too Large:  %d\n", s.StatusCounts[http.StatusRequestEntityTooLarge])
	fmt.Fprintf(&b, "  429 RateLimit:  %d\n", s.StatusCounts[http.StatusTooManyRequests])
	fmt.Fprintf(&b, "  500 Upstream:   %d\n", s.StatusCounts[http.StatusInternalServerError])
	fmt.Fprintf(&b, "  502 BadGW:      %d\n", s.StatusCounts[http.StatusBadGateway])
	fmt.Fprintf(&b, "  503 Breaker:    %d\n", s.StatusCounts[http.StatusServiceUnavailable])
	fmt.Fprintf(&b, "  504 Timeout:    %d\n", s.StatusCounts[http.StatusGatewayTimeout])
	fmt.Fprintf(&b, "  Other HTTP:     %d\n", s.OtherCount)
	fmt.Fprintf(&b, "  Transport Err:  %d\n", s.TransportErrors)
	b.WriteString("\nLatency Percentiles:\n")
	fmt.Fprintf(&b, "  p50:            %s\n", s.P50.Round(time.Microsecond))
	fmt.Fprintf(&b, "  p95:            %s\n", s.P95.Round(time.Microsecond))
	fmt.Fprintf(&b, "  p99:            %s\n", s.P99.Round(time.Microsecond))

	if cfg.mode == modeChaos {
		b.WriteString("\nChaos & Circuit Breaker Timing:\n")
		if s.ChaosTriggered && s.TimeToFirst503 > 0 {
			fmt.Fprintf(&b, "  Trip (first 503):      %s after orders outage\n", s.TimeToFirst503.Round(time.Millisecond))
		} else {
			b.WriteString("  Trip (first 503):      not observed\n")
		}
		if s.OrdersRestored && s.TimeToRecovery > 0 {
			fmt.Fprintf(&b, "  Recovery (first 200):  %s after orders restore\n", s.TimeToRecovery.Round(time.Millisecond))
		} else {
			b.WriteString("  Recovery (first 200):  not observed\n")
		}
	}

	return b.String()
}

func validateConfig(cfg simConfig) error {
	switch cfg.mode {
	case modeSim, modeLoad, modeChaos:
	default:
		return fmt.Errorf("invalid mode %q (expected sim, chaos, or load)", cfg.mode)
	}
	if strings.TrimSpace(cfg.targetURL) == "" {
		return errors.New("target URL must not be empty")
	}
	if cfg.duration <= 0 {
		return errors.New("duration must be positive")
	}
	if cfg.workers <= 0 {
		return errors.New("workers must be positive")
	}
	if cfg.mode == modeChaos {
		if strings.TrimSpace(cfg.ordersChaosURL) == "" {
			return errors.New("orders-chaos URL must not be empty in chaos mode")
		}
		if cfg.oversizedBytes <= 0 {
			return errors.New("oversized-bytes must be positive in chaos mode")
		}
	}
	return nil
}

func runSimulation(ctx context.Context, cfg simConfig, out io.Writer) (simSummary, error) {
	if err := validateConfig(cfg); err != nil {
		return simSummary{}, err
	}
	if out == nil {
		out = io.Discard
	}

	targetBase := strings.TrimRight(cfg.targetURL, "/")
	chaosBase := strings.TrimRight(cfg.ordersChaosURL, "/")

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   3 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			MaxIdleConns:        cfg.workers * 2,
			MaxIdleConnsPerHost: cfg.workers * 2,
			IdleConnTimeout:     30 * time.Second,
		},
	}
	defer client.CloseIdleConnections()

	var oversizedPayload []byte
	if cfg.mode == modeChaos {
		oversizedPayload = bytes.Repeat([]byte("x"), cfg.oversizedBytes)
	}

	start := time.Now()
	stats := newStatsCollector(start)
	runCtx, cancel := context.WithTimeout(ctx, cfg.duration)
	defer cancel()

	var wg sync.WaitGroup

	// Progress reporter goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				snap := stats.snapshot(time.Since(start))
				fmt.Fprintf(
					out,
					"[%4.1fs] total=%d 200=%d 429=%d 503=%d p99=%s\n",
					snap.Elapsed.Seconds(),
					snap.Total,
					snap.StatusCounts[http.StatusOK],
					snap.StatusCounts[http.StatusTooManyRequests],
					snap.StatusCounts[http.StatusServiceUnavailable],
					snap.P99.Round(time.Microsecond),
				)
			}
		}
	}()

	// Automated chaos controller for -mode chaos.
	if cfg.mode == modeChaos {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runChaosTimeline(runCtx, client, chaosBase, cfg.duration, stats, out)
		}()
	}

	// Traffic worker goroutines.
	for id := range cfg.workers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			runWorker(runCtx, workerID, cfg, targetBase, client, oversizedPayload, stats)
		}(id)
	}

	wg.Wait()
	return stats.snapshot(time.Since(start)), nil
}

func runChaosTimeline(
	ctx context.Context,
	client *http.Client,
	chaosBase string,
	duration time.Duration,
	stats *statsCollector,
	out io.Writer,
) {
	triggerAfter := duration / 5
	restoreAfter := (duration * 35) / 100

	if !waitWithContext(ctx, triggerAfter) {
		return
	}

	if err := postChaosToggle(ctx, client, chaosBase); err != nil {
		fmt.Fprintf(out, "[chaos] failed to toggle orders down: %v\n", err)
		return
	}
	stats.markChaosTriggered(time.Now())
	fmt.Fprintln(out, "[chaos] orders upstream toggled DOWN (500s injected)")

	// Guarantee orders is toggled back up if the simulation ends or is interrupted early.
	restored := false
	defer func() {
		if restored {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = postChaosToggle(cleanupCtx, client, chaosBase)
	}()

	if !waitWithContext(ctx, restoreAfter) {
		return
	}

	if err := postChaosToggle(ctx, client, chaosBase); err != nil {
		fmt.Fprintf(out, "[chaos] failed to restore orders: %v\n", err)
		return
	}
	restored = true
	stats.markOrdersRestored(time.Now())
	fmt.Fprintln(out, "[chaos] orders upstream restored UP (awaiting cooldown recovery)")
}

func postChaosToggle(ctx context.Context, client *http.Client, chaosBase string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, chaosBase+"/chaos/toggle-orders-down", nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("chaos toggle returned status %d", resp.StatusCode)
	}
	return nil
}

func runWorker(
	ctx context.Context,
	workerID int,
	cfg simConfig,
	targetBase string,
	client *http.Client,
	oversizedPayload []byte,
	stats *statsCollector,
) {
	routes := []string{
		"/api/v1/users/42",
		"/api/v1/orders/42",
		"/api/v1/dashboard/42",
	}

	step := workerID
	for ctx.Err() == nil {
		step++
		method := http.MethodGet
		path := routes[step%len(routes)]
		apiKey := cfg.proKey
		var bodyReader io.Reader

		switch cfg.mode {
		case modeSim:
			if workerID%3 == 0 {
				apiKey = cfg.freeKey
			}
		case modeChaos:
			switch {
			case step%19 == 0:
				// Bad key probe -> expects 401.
				apiKey = "invalid-chaos-key"
			case step%23 == 0:
				// Oversized payload probe -> expects 413.
				method = http.MethodPost
				path = "/api/v1/orders"
				bodyReader = bytes.NewReader(oversizedPayload)
			case workerID%3 == 0:
				apiKey = cfg.freeKey
			}
		case modeLoad:
			// Full speed with pro key to maximize concurrency throughput.
		}

		reqStart := time.Now()
		req, err := http.NewRequestWithContext(ctx, method, targetBase+path, bodyReader)
		if err != nil {
			stats.record(path, 0, time.Since(reqStart), err, time.Now())
			continue
		}
		req.Header.Set("X-API-Key", apiKey)

		resp, err := client.Do(req)
		if err != nil {
			stats.record(path, 0, time.Since(reqStart), err, time.Now())
		} else {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			stats.record(path, resp.StatusCode, time.Since(reqStart), nil, time.Now())
		}

		switch cfg.mode {
		case modeSim:
			if !waitWithContext(ctx, 25*time.Millisecond) {
				return
			}
		case modeChaos:
			if !waitWithContext(ctx, 15*time.Millisecond) {
				return
			}
		}
	}
}

func waitWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func main() {
	mode := flag.String("mode", modeSim, "simulation mode: sim, chaos, or load")
	chaosFlag := flag.Bool("chaos", false, "shortcut for -mode chaos")
	target := flag.String("target", "http://localhost:8080", "Lintel gateway base URL")
	ordersChaos := flag.String("orders-chaos", "http://localhost:9002", "mock-upstream orders base URL for chaos toggles")
	duration := flag.Duration("duration", 12*time.Second, "total simulation duration")
	workers := flag.Int("workers", 8, "concurrent worker goroutines")
	freeKey := flag.String("free-key", "dev-free-key", "API key for free-tier simulated tenant")
	proKey := flag.String("pro-key", "dev-pro-key", "API key for pro-tier simulated tenant")
	oversizedBytes := flag.Int("oversized-bytes", 2<<20, "payload size in bytes for chaos 413 probes")
	flag.Parse()

	resolvedMode := *mode
	if *chaosFlag {
		resolvedMode = modeChaos
	}

	cfg := simConfig{
		mode:           resolvedMode,
		targetURL:      *target,
		ordersChaosURL: *ordersChaos,
		duration:       *duration,
		workers:        *workers,
		freeKey:        *freeKey,
		proKey:         *proKey,
		oversizedBytes: *oversizedBytes,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	summary, err := runSimulation(ctx, cfg, os.Stdout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "simulator error: %v\n", err)
		os.Exit(1)
	}

	fmt.Print(formatSummary(cfg, summary))
}

