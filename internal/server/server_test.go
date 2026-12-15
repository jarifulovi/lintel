package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"lintel/internal/config"
	"lintel/internal/middleware"
	"lintel/internal/proxy"
)

const (
	testFreeKey = "dev-free-key"
	testProKey  = "dev-pro-key"
)

func newTestConfig(usersURL, ordersURL string, maxBodyBytes int64) *config.Config {
	return &config.Config{
		Server: config.ServerConfig{
			Addr:              "127.0.0.1:0",
			ReadHeaderTimeout: 2 * time.Second,
			WriteTimeout:      5 * time.Second,
			IdleTimeout:       10 * time.Second,
			ShutdownTimeout:   3 * time.Second,
			MaxBodyBytes:      maxBodyBytes,
		},
		Tiers: map[string]config.TierConfig{
			"free": {RatePerSec: 2, Burst: 5},
			"pro":  {RatePerSec: 20, Burst: 50},
		},
		RateLimiter: config.RateLimiterConfig{
			EvictionInterval: 1 * time.Minute,
			IdleTTL:          5 * time.Minute,
		},
		Tenants: []config.TenantConfig{
			{
				ID:           "tenant-alpha",
				Tier:         "free",
				APIKeySHA256: "febebc1a5231ad4ef499c130454eae792d647fb73f8430d0ca286ee813f66827",
			},
			{
				ID:           "tenant-beta",
				Tier:         "pro",
				APIKeySHA256: "932c4d96fbf708dc20ff24470c3d1d144c63bf401bfcc38304de00e5c9cd7c09",
			},
		},
		Upstreams: map[string]config.UpstreamConfig{
			"users": {
				Prefix:                "/api/v1/users",
				StripPrefix:           "/api/v1",
				Target:                usersURL,
				ResponseHeaderTimeout: 2 * time.Second,
				CircuitBreaker: config.CircuitBreakerConfig{
					FailureThreshold:  5,
					Cooldown:          15 * time.Second,
					HalfOpenMaxProbes: 2,
				},
			},
			"orders": {
				Prefix:                "/api/v1/orders",
				StripPrefix:           "/api/v1",
				Target:                ordersURL,
				ResponseHeaderTimeout: 2 * time.Second,
				CircuitBreaker: config.CircuitBreakerConfig{
					FailureThreshold:  5,
					Cooldown:          15 * time.Second,
					HalfOpenMaxProbes: 2,
				},
			},
		},
		Aggregator: config.AggregatorConfig{
			DashboardTimeout: 2 * time.Second,
		},
	}
}

func TestServer_Probes(t *testing.T) {
	users := httptest.NewServer(http.NewServeMux())
	defer users.Close()
	orders := httptest.NewServer(http.NewServeMux())
	defer orders.Close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	srv, err := New(newTestConfig(users.URL, orders.URL, 1024), logger)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	assertProbe := func(path string, wantCode int, wantStatus string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec, req)

		if rec.Code != wantCode {
			t.Fatalf("%s: expected %d, got %d", path, wantCode, rec.Code)
		}
		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s: invalid JSON: %v", path, err)
		}
		if body["status"] != wantStatus {
			t.Fatalf("%s: expected status %q, got %q", path, wantStatus, body["status"])
		}
	}

	assertProbe("/healthz", http.StatusOK, "ok")
	assertProbe("/readyz", http.StatusServiceUnavailable, "not_ready")

	srv.Readiness().SetReady(true)
	assertProbe("/readyz", http.StatusOK, "ready")

	srv.Readiness().SetReady(false)
	assertProbe("/readyz", http.StatusServiceUnavailable, "not_ready")
}

func TestServer_ProxyRoutingAndSecurity(t *testing.T) {
	var usersPath, usersQuery, usersForwardedFor, usersTenant, usersReqID string
	users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		usersPath = r.URL.Path
		usersQuery = r.URL.RawQuery
		usersForwardedFor = r.Header.Get("X-Forwarded-For")
		usersTenant = r.Header.Get(proxy.HeaderTenantID)
		usersReqID = r.Header.Get(middleware.HeaderRequestID)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"service":"users"}`))
	}))
	defer users.Close()

	var ordersPath string
	orders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ordersPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"service":"orders"}`))
	}))
	defer orders.Close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	srv, err := New(newTestConfig(users.URL, orders.URL, 1024), logger)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	t.Run("routes users subpath with query and injects verified tenant id", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/users/42?role=admin", nil)
		req.RemoteAddr = "198.51.100.10:5555"
		req.Header.Set("X-Forwarded-For", "1.2.3.4")
		req.Header.Set(proxy.HeaderTenantID, "spoofed-tenant")
		req.Header.Set(middleware.HeaderAPIKey, testFreeKey)
		rec := httptest.NewRecorder()

		srv.Router().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d (%s)", rec.Code, rec.Body.String())
		}
		if usersPath != "/users/42" {
			t.Fatalf("expected upstream path '/users/42', got %q", usersPath)
		}
		if usersQuery != "role=admin" {
			t.Fatalf("expected query 'role=admin', got %q", usersQuery)
		}
		if strings.Contains(usersForwardedFor, "1.2.3.4") {
			t.Fatalf("expected spoofed X-Forwarded-For to be stripped, got %q", usersForwardedFor)
		}
		if usersTenant != "tenant-alpha" {
			t.Fatalf("expected verified X-Tenant-Id 'tenant-alpha', got %q", usersTenant)
		}
		respReqID := rec.Header().Get(middleware.HeaderRequestID)
		if respReqID == "" || usersReqID != respReqID {
			t.Fatalf("expected matching X-Request-Id in response (%q) and upstream (%q)", respReqID, usersReqID)
		}
	})

	t.Run("routes exact prefix and orders subpath", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/orders/99", nil)
		req.Header.Set(middleware.HeaderAPIKey, testProKey)
		rec := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if ordersPath != "/orders/99" {
			t.Fatalf("expected '/orders/99', got %q", ordersPath)
		}

		exactReq := httptest.NewRequest(http.MethodGet, "/api/v1/orders", nil)
		exactReq.Header.Set(middleware.HeaderAPIKey, testProKey)
		exactRec := httptest.NewRecorder()
		srv.Router().ServeHTTP(exactRec, exactReq)

		if exactRec.Code != http.StatusOK {
			t.Fatalf("expected 200 for exact prefix, got %d", exactRec.Code)
		}
		if ordersPath != "/orders" {
			t.Fatalf("expected '/orders', got %q", ordersPath)
		}
	})

	t.Run("returns JSON 404 for unknown route", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/unknown", nil)
		rec := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec, req)

		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected 404, got %d", rec.Code)
		}
		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("expected JSON 404 body: %v", err)
		}
		if body["error"] != "not found" {
			t.Fatalf("expected 'not found', got %q", body["error"])
		}
	})
}

func TestServer_BodyLimitEnforced(t *testing.T) {
	users := httptest.NewServer(http.NewServeMux())
	defer users.Close()
	orders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusCreated)
	}))
	defer orders.Close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	srv, err := New(newTestConfig(users.URL, orders.URL, 16), logger)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/v1/orders", strings.NewReader(strings.Repeat("a", 64)))
	req.Header.Set(middleware.HeaderAPIKey, testProKey)
	rec := httptest.NewRecorder()
	srv.Router().ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 Request Entity Too Large, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestServer_GracefulShutdownLifecycle(t *testing.T) {
	users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"user":7,"path":"` + r.URL.Path + `"}`))
	}))
	defer users.Close()
	orders := httptest.NewServer(http.NewServeMux())
	defer orders.Close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	srv, err := New(newTestConfig(users.URL, orders.URL, 1024), logger)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ctx, ln)
	}()

	baseURL := "http://" + ln.Addr().String()
	client := &http.Client{Timeout: 2 * time.Second}

	// Wait briefly until Serve flips readiness and begins accepting traffic.
	deadline := time.Now().Add(2 * time.Second)
	for {
		resp, err := client.Get(baseURL + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("timed out waiting for /readyz 200")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Send a real authenticated HTTP request through the live TCP listener to the proxied upstream.
	proxyReq, err := http.NewRequest(http.MethodGet, baseURL+"/api/v1/users/7", nil)
	if err != nil {
		cancel()
		t.Fatalf("NewRequest: %v", err)
	}
	proxyReq.Header.Set(middleware.HeaderAPIKey, testFreeKey)

	resp, err := client.Do(proxyReq)
	if err != nil {
		cancel()
		t.Fatalf("GET /api/v1/users/7: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		cancel()
		t.Fatalf("expected 200 from live proxy, got %d (%s)", resp.StatusCode, string(bodyBytes))
	}
	if !strings.Contains(string(bodyBytes), `"/users/7"`) {
		cancel()
		t.Fatalf("expected upstream path '/users/7' in body, got %s", string(bodyBytes))
	}

	// Trigger graceful shutdown.
	cancel()
	if err := <-serveDone; err != nil {
		t.Fatalf("expected nil shutdown error, got: %v", err)
	}
	if srv.Readiness().IsReady() {
		t.Fatal("expected readiness to be false after shutdown")
	}
}

func TestServer_AuthEnforcement(t *testing.T) {
	var upstreamHits atomic.Int64
	users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer users.Close()
	orders := httptest.NewServer(http.NewServeMux())
	defer orders.Close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	srv, err := New(newTestConfig(users.URL, orders.URL, 1024), logger)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv.Readiness().SetReady(true)

	t.Run("probes work without api key", func(t *testing.T) {
		for _, path := range []string{"/healthz", "/readyz"} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			srv.Router().ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("%s: expected 200 without api key, got %d", path, rec.Code)
			}
		}
	})

	t.Run("missing or invalid api key returns 401 and never reaches upstream", func(t *testing.T) {
		for _, key := range []string{"", "invalid-key"} {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/users/42", nil)
			if key != "" {
				req.Header.Set(middleware.HeaderAPIKey, key)
			}
			rec := httptest.NewRecorder()
			srv.Router().ServeHTTP(rec, req)

			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("key %q: expected 401, got %d", key, rec.Code)
			}
		}
		if hits := upstreamHits.Load(); hits != 0 {
			t.Fatalf("expected 0 upstream hits for unauthenticated requests, got %d", hits)
		}
	})
}

func TestServer_RateLimitAndTenantIsolation(t *testing.T) {
	var upstreamHits atomic.Int64
	var lastTenant atomic.Value

	users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		lastTenant.Store(r.Header.Get(proxy.HeaderTenantID))
		w.WriteHeader(http.StatusOK)
	}))
	defer users.Close()
	orders := httptest.NewServer(http.NewServeMux())
	defer orders.Close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	srv, err := New(newTestConfig(users.URL, orders.URL, 1024), logger)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Exhaust the free tenant burst (5).
	for i := range 5 {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/users/1", nil)
		req.Header.Set(middleware.HeaderAPIKey, testFreeKey)
		rec := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("free request %d: expected 200, got %d", i+1, rec.Code)
		}
		if rec.Header().Get(middleware.HeaderRateLimitLimit) != "5" {
			t.Fatalf("expected X-RateLimit-Limit 5, got %q", rec.Header().Get(middleware.HeaderRateLimitLimit))
		}
		if rec.Header().Get(middleware.HeaderRateLimitRemaining) != strconv.Itoa(4-i) {
			t.Fatalf("expected X-RateLimit-Remaining %d, got %q", 4-i, rec.Header().Get(middleware.HeaderRateLimitRemaining))
		}
	}

	// 6th free request must be shed with 429 + Retry-After and must not reach upstream.
	throttledReq := httptest.NewRequest(http.MethodGet, "/api/v1/users/1", nil)
	throttledReq.Header.Set(middleware.HeaderAPIKey, testFreeKey)
	throttledRec := httptest.NewRecorder()
	srv.Router().ServeHTTP(throttledRec, throttledReq)

	if throttledRec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 on 6th free request, got %d", throttledRec.Code)
	}
	if throttledRec.Header().Get(middleware.HeaderRateLimitRemaining) != "0" {
		t.Fatalf("expected X-RateLimit-Remaining 0, got %q", throttledRec.Header().Get(middleware.HeaderRateLimitRemaining))
	}
	retryAfter, err := strconv.Atoi(throttledRec.Header().Get(middleware.HeaderRetryAfter))
	if err != nil || retryAfter < 1 {
		t.Fatalf("expected numeric Retry-After >= 1, got %q (%v)", throttledRec.Header().Get(middleware.HeaderRetryAfter), err)
	}
	if hits := upstreamHits.Load(); hits != 5 {
		t.Fatalf("expected throttled request not to hit upstream (want 5 hits, got %d)", hits)
	}

	// Pro tenant remains unaffected and receives verified X-Tenant-Id downstream.
	proReq := httptest.NewRequest(http.MethodGet, "/api/v1/users/1", nil)
	proReq.Header.Set(middleware.HeaderAPIKey, testProKey)
	proRec := httptest.NewRecorder()
	srv.Router().ServeHTTP(proRec, proReq)

	if proRec.Code != http.StatusOK {
		t.Fatalf("expected pro tenant to succeed with 200, got %d", proRec.Code)
	}
	if got, _ := lastTenant.Load().(string); got != "tenant-beta" {
		t.Fatalf("expected downstream X-Tenant-Id 'tenant-beta', got %q", got)
	}
	if proRec.Header().Get(middleware.HeaderRateLimitLimit) != "50" {
		t.Fatalf("expected pro X-RateLimit-Limit 50, got %q", proRec.Header().Get(middleware.HeaderRateLimitLimit))
	}
	if proRec.Header().Get(middleware.HeaderRateLimitRemaining) != "49" {
		t.Fatalf("expected pro X-RateLimit-Remaining 49, got %q", proRec.Header().Get(middleware.HeaderRateLimitRemaining))
	}
}

func TestServer_CircuitBreakerIsolationAndRecovery(t *testing.T) {
	users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"service":"users"}`))
	}))
	defer users.Close()

	var ordersStatus atomic.Int32
	ordersStatus.Store(http.StatusInternalServerError)
	var ordersHits atomic.Int64

	orders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ordersHits.Add(1)
		w.WriteHeader(int(ordersStatus.Load()))
	}))
	defer orders.Close()

	cfg := newTestConfig(users.URL, orders.URL, 1024)
	ordersCfg := cfg.Upstreams["orders"]
	ordersCfg.CircuitBreaker = config.CircuitBreakerConfig{
		FailureThreshold:  3,
		Cooldown:          50 * time.Millisecond,
		HalfOpenMaxProbes: 1,
	}
	cfg.Upstreams["orders"] = ordersCfg

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	srv, err := New(cfg, logger)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// 3 consecutive 500s on orders trip only the orders breaker.
	for i := range 3 {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/orders/1", nil)
		req.Header.Set(middleware.HeaderAPIKey, testProKey)
		rec := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("orders failure %d: expected 500, got %d", i+1, rec.Code)
		}
	}

	// Next orders call fails fast with 503 without hitting orders upstream.
	hitsBeforeOpen := ordersHits.Load()
	openReq := httptest.NewRequest(http.MethodGet, "/api/v1/orders/1", nil)
	openReq.Header.Set(middleware.HeaderAPIKey, testProKey)
	openRec := httptest.NewRecorder()
	srv.Router().ServeHTTP(openRec, openReq)
	if openRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when orders breaker open, got %d", openRec.Code)
	}
	if ordersHits.Load() != hitsBeforeOpen {
		t.Fatalf("expected orders not to be called when breaker open (got %d, want %d)", ordersHits.Load(), hitsBeforeOpen)
	}

	// Users upstream remains isolated and healthy (200).
	usersReq := httptest.NewRequest(http.MethodGet, "/api/v1/users/1", nil)
	usersReq.Header.Set(middleware.HeaderAPIKey, testProKey)
	usersRec := httptest.NewRecorder()
	srv.Router().ServeHTTP(usersRec, usersReq)
	if usersRec.Code != http.StatusOK {
		t.Fatalf("expected users upstream unaffected (200), got %d", usersRec.Code)
	}

	// Cooldown expires and healthy orders recovers.
	ordersStatus.Store(http.StatusOK)
	time.Sleep(60 * time.Millisecond)

	recReq := httptest.NewRequest(http.MethodGet, "/api/v1/orders/1", nil)
	recReq.Header.Set(middleware.HeaderAPIKey, testProKey)
	recRec := httptest.NewRecorder()
	srv.Router().ServeHTTP(recRec, recReq)
	if recRec.Code != http.StatusOK {
		t.Fatalf("expected orders to recover with 200, got %d", recRec.Code)
	}
}

func TestServer_DashboardBFF(t *testing.T) {
	var usersBlockOnCancel atomic.Bool
	usersCanceled := make(chan struct{})
	usersStarted := make(chan struct{})

	users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get(proxy.HeaderTenantID); got != "tenant-beta" {
			t.Errorf("users expected X-Tenant-Id 'tenant-beta', got %q", got)
		}
		if usersBlockOnCancel.Load() {
			close(usersStarted)
			<-r.Context().Done()
			close(usersCanceled)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"42","name":"Ada"}`))
	}))
	defer users.Close()

	var ordersStatus atomic.Int32
	ordersStatus.Store(http.StatusOK)
	var ordersHits atomic.Int64

	orders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ordersHits.Add(1)
		if got := r.Header.Get(proxy.HeaderTenantID); got != "tenant-beta" {
			t.Errorf("orders expected X-Tenant-Id 'tenant-beta', got %q", got)
		}
		if usersBlockOnCancel.Load() {
			<-usersStarted
		}
		status := int(ordersStatus.Load())
		if status != http.StatusOK {
			w.WriteHeader(status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"id":"ord-1"}]`))
	}))
	defer orders.Close()

	cfg := newTestConfig(users.URL, orders.URL, 1024)
	ordersCfg := cfg.Upstreams["orders"]
	ordersCfg.CircuitBreaker = config.CircuitBreakerConfig{
		FailureThreshold:  2,
		Cooldown:          time.Minute,
		HalfOpenMaxProbes: 1,
	}
	cfg.Upstreams["orders"] = ordersCfg

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	srv, err := New(cfg, logger)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	t.Run("requires authentication", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/42", nil)
		rec := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 without API key, got %d", rec.Code)
		}
	})

	t.Run("merges users and orders with rate-limit headers", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/42", nil)
		req.Header.Set(middleware.HeaderAPIKey, testProKey)
		rec := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d (%s)", rec.Code, rec.Body.String())
		}
		if rec.Header().Get(middleware.HeaderRateLimitLimit) != "50" {
			t.Fatalf("expected X-RateLimit-Limit 50, got %q", rec.Header().Get(middleware.HeaderRateLimitLimit))
		}

		var body struct {
			User   map[string]string `json:"user"`
			Orders []map[string]any  `json:"orders"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("invalid dashboard JSON: %v", err)
		}
		if body.User["name"] != "Ada" || len(body.Orders) != 1 || body.Orders[0]["id"] != "ord-1" {
			t.Fatalf("unexpected dashboard payload: %+v", body)
		}
	})

	t.Run("cancels sibling in flight on 500 and short-circuits 503 when breaker opens", func(t *testing.T) {
		usersBlockOnCancel.Store(true)
		ordersStatus.Store(http.StatusInternalServerError)

		// 1st failure: returns 502 and cancels in-flight users call.
		req1 := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/42", nil)
		req1.Header.Set(middleware.HeaderAPIKey, testProKey)
		rec1 := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec1, req1)

		if rec1.Code != http.StatusBadGateway {
			t.Fatalf("expected 502 on orders 500, got %d (%s)", rec1.Code, rec1.Body.String())
		}
		select {
		case <-usersCanceled:
		case <-time.After(time.Second):
			t.Fatal("expected sibling users request to cancel immediately")
		}

		// Reset blocking flag and trigger 2nd failure via orders proxy to reach FailureThreshold=2.
		usersBlockOnCancel.Store(false)
		req2 := httptest.NewRequest(http.MethodGet, "/api/v1/orders/1", nil)
		req2.Header.Set(middleware.HeaderAPIKey, testProKey)
		rec2 := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500 on 2nd orders failure, got %d", rec2.Code)
		}

		// Now orders breaker is Open -> dashboard must short-circuit with 503 without hitting orders.
		hitsBeforeOpen := ordersHits.Load()
		req3 := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/42", nil)
		req3.Header.Set(middleware.HeaderAPIKey, testProKey)
		rec3 := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec3, req3)

		if rec3.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 when orders breaker open, got %d (%s)", rec3.Code, rec3.Body.String())
		}
		if ordersHits.Load() != hitsBeforeOpen {
			t.Fatalf("expected 0 hits to open orders upstream (got %d, want %d)", ordersHits.Load(), hitsBeforeOpen)
		}
	})
}

func TestServer_MetricsEndpoint(t *testing.T) {
	users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1"}`))
	}))
	defer users.Close()

	orders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer orders.Close()

	cfg := newTestConfig(users.URL, orders.URL, 1024)
	cfg.Metrics.IncludeTenantLabel = true
	ordersCfg := cfg.Upstreams["orders"]
	ordersCfg.CircuitBreaker = config.CircuitBreakerConfig{
		FailureThreshold:  2,
		Cooldown:          time.Minute,
		HalfOpenMaxProbes: 1,
	}
	cfg.Upstreams["orders"] = ordersCfg

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	srv, err := New(cfg, logger)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	scrape := func() string {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		rec := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /metrics: expected 200 without API key, got %d", rec.Code)
		}
		return rec.Body.String()
	}

	initial := scrape()
	if !strings.Contains(initial, `lintel_circuit_breaker_state{upstream="orders"} 0`) ||
		!strings.Contains(initial, `lintel_circuit_breaker_state{upstream="users"} 0`) {
		t.Fatalf("expected initial closed breaker gauges in:\n%s", initial)
	}

	// 1) Unauthenticated request -> 401.
	unauthReq := httptest.NewRequest(http.MethodGet, "/api/v1/users/1", nil)
	unauthRec := httptest.NewRecorder()
	srv.Router().ServeHTTP(unauthRec, unauthReq)
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", unauthRec.Code)
	}

	// 2) Free tenant burst (5x 200) + 1x 429.
	for i := range 6 {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/users/1", nil)
		req.Header.Set(middleware.HeaderAPIKey, testFreeKey)
		rec := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec, req)
		if i < 5 && rec.Code != http.StatusOK {
			t.Fatalf("free request %d: expected 200, got %d", i+1, rec.Code)
		}
		if i == 5 && rec.Code != http.StatusTooManyRequests {
			t.Fatalf("free request 6: expected 429, got %d", rec.Code)
		}
	}

	// 3) Trip orders circuit breaker (2x 500) + 1x 503.
	for i := range 3 {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/orders/1", nil)
		req.Header.Set(middleware.HeaderAPIKey, testProKey)
		rec := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec, req)
		if i < 2 && rec.Code != http.StatusInternalServerError {
			t.Fatalf("orders request %d: expected 500, got %d", i+1, rec.Code)
		}
		if i == 2 && rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("orders request 3: expected 503, got %d", rec.Code)
		}
	}

	body := scrape()
	expected := []string{
		`lintel_http_requests_total{method="GET",route="/api/v1/users/*path",status="401",tenant="anonymous"} 1`,
		`lintel_http_requests_total{method="GET",route="/api/v1/users/*path",status="200",tenant="tenant-alpha"} 5`,
		`lintel_http_requests_total{method="GET",route="/api/v1/users/*path",status="429",tenant="tenant-alpha"} 1`,
		`lintel_http_requests_total{method="GET",route="/api/v1/orders/*path",status="500",tenant="tenant-beta"} 2`,
		`lintel_http_requests_total{method="GET",route="/api/v1/orders/*path",status="503",tenant="tenant-beta"} 1`,
		`lintel_rate_limit_rejected_total{tier="free",tenant="tenant-alpha"} 1`,
		`lintel_circuit_breaker_state{upstream="orders"} 1`,
		`lintel_circuit_breaker_state{upstream="users"} 0`,
		`lintel_circuit_breaker_transitions_total{upstream="orders",from="closed",to="open"} 1`,
	}
	for _, line := range expected {
		if !strings.Contains(body, line) {
			t.Fatalf("expected /metrics to contain %q\nfull body:\n%s", line, body)
		}
	}
}

