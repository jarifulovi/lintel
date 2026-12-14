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
	"strings"
	"testing"
	"time"

	"lintel/internal/config"
	"lintel/internal/middleware"
	"lintel/internal/proxy"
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
			},
			"orders": {
				Prefix:                "/api/v1/orders",
				StripPrefix:           "/api/v1",
				Target:                ordersURL,
				ResponseHeaderTimeout: 2 * time.Second,
			},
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

	t.Run("routes users subpath with query and scrubs spoofed headers", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/users/42?role=admin", nil)
		req.RemoteAddr = "198.51.100.10:5555"
		req.Header.Set("X-Forwarded-For", "1.2.3.4")
		req.Header.Set(proxy.HeaderTenantID, "spoofed-tenant")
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
		if usersTenant != "" {
			t.Fatalf("expected spoofed X-Tenant-Id to be stripped, got %q", usersTenant)
		}
		respReqID := rec.Header().Get(middleware.HeaderRequestID)
		if respReqID == "" || usersReqID != respReqID {
			t.Fatalf("expected matching X-Request-Id in response (%q) and upstream (%q)", respReqID, usersReqID)
		}
	})

	t.Run("routes exact prefix and orders subpath", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/orders/99", nil)
		rec := httptest.NewRecorder()
		srv.Router().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if ordersPath != "/orders/99" {
			t.Fatalf("expected '/orders/99', got %q", ordersPath)
		}

		exactReq := httptest.NewRequest(http.MethodGet, "/api/v1/orders", nil)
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

	// Send a real HTTP request through the live TCP listener to the proxied upstream.
	resp, err := client.Get(baseURL + "/api/v1/users/7")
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

