package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"lintel/internal/middleware"
)

func init() {
	gin.SetMode(gin.TestMode)
}

type failingResolver struct {
	err error
}

func (f failingResolver) Resolve(_ context.Context) (*url.URL, error) {
	return nil, f.err
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	parsed, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse url %q: %v", raw, err)
	}
	return parsed
}

func newTestLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, nil))
}

func TestProxy_RewriteAndQueryPreservation(t *testing.T) {
	var receivedPath string
	var receivedRawQuery string

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedPath = r.URL.Path
		receivedRawQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":42}`))
	}))
	defer upstream.Close()

	var logBuf bytes.Buffer
	resolver, err := NewStaticResolver(mustParseURL(t, upstream.URL))
	if err != nil {
		t.Fatalf("NewStaticResolver: %v", err)
	}

	handler, err := NewHandler("users", "/api/v1", resolver, NewTransport(2*time.Second), NewBufferPool(0), newTestLogger(&logBuf))
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	r := gin.New()
	r.Any("/api/v1/users", handler)
	r.Any("/api/v1/users/*path", handler)
	r.Any("/api/v1", handler)

	cases := []struct {
		name         string
		reqTarget    string
		expectedPath string
		expectedQ    string
	}{
		{
			name:         "nested path and query",
			reqTarget:    "/api/v1/users/42?include=roles",
			expectedPath: "/users/42",
			expectedQ:    "include=roles",
		},
		{
			name:         "service root path",
			reqTarget:    "/api/v1/users",
			expectedPath: "/users",
			expectedQ:    "",
		},
		{
			name:         "exact strip prefix becomes slash",
			reqTarget:    "/api/v1",
			expectedPath: "/",
			expectedQ:    "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.reqTarget, nil)
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200, got %d (%s)", rec.Code, rec.Body.String())
			}
			if receivedPath != tc.expectedPath {
				t.Fatalf("expected upstream path %q, got %q", tc.expectedPath, receivedPath)
			}
			if receivedRawQuery != tc.expectedQ {
				t.Fatalf("expected upstream query %q, got %q", tc.expectedQ, receivedRawQuery)
			}
		})
	}
}

func TestProxy_HeaderAntiSpoofingAndInjection(t *testing.T) {
	type capturedHeaders struct {
		XForwardedFor  string
		XForwardedHost string
		XTenantID      string
		XRequestID     string
	}

	var captured capturedHeaders
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured = capturedHeaders{
			XForwardedFor:  r.Header.Get("X-Forwarded-For"),
			XForwardedHost: r.Header.Get("X-Forwarded-Host"),
			XTenantID:      r.Header.Get(HeaderTenantID),
			XRequestID:     r.Header.Get(middleware.HeaderRequestID),
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	var logBuf bytes.Buffer
	resolver, err := NewStaticResolver(mustParseURL(t, upstream.URL))
	if err != nil {
		t.Fatalf("NewStaticResolver: %v", err)
	}
	handler, err := NewHandler("users", "/api/v1", resolver, NewTransport(2*time.Second), NewBufferPool(4096), newTestLogger(&logBuf))
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	t.Run("scrubs spoofed forwarding and tenant headers when unauthenticated", func(t *testing.T) {
		r := gin.New()
		r.Use(middleware.RequestID())
		r.Any("/api/v1/users/*path", handler)

		req := httptest.NewRequest(http.MethodGet, "/api/v1/users/1", nil)
		req.RemoteAddr = "192.0.2.10:12345"
		req.Host = "gateway.internal"
		req.Header.Set("X-Forwarded-For", "1.2.3.4")
		req.Header.Set("X-Forwarded-Host", "evil.example")
		req.Header.Set(HeaderTenantID, "spoofed-admin")
		req.Header.Set(middleware.HeaderRequestID, "req-spoof-check")

		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if captured.XTenantID != "" {
			t.Fatalf("expected spoofed X-Tenant-Id to be stripped, got %q", captured.XTenantID)
		}
		if strings.Contains(captured.XForwardedFor, "1.2.3.4") {
			t.Fatalf("expected spoofed X-Forwarded-For to be stripped, got %q", captured.XForwardedFor)
		}
		if captured.XForwardedHost == "evil.example" {
			t.Fatalf("expected spoofed X-Forwarded-Host to be replaced, got %q", captured.XForwardedHost)
		}
		if captured.XRequestID != "req-spoof-check" {
			t.Fatalf("expected X-Request-Id 'req-spoof-check', got %q", captured.XRequestID)
		}
	})

	t.Run("injects verified tenant id from context", func(t *testing.T) {
		r := gin.New()
		r.Use(middleware.RequestID())
		r.Use(func(c *gin.Context) {
			c.Request = c.Request.WithContext(middleware.WithTenantID(c.Request.Context(), "tenant-pro"))
			c.Next()
		})
		r.Any("/api/v1/users/*path", handler)

		req := httptest.NewRequest(http.MethodGet, "/api/v1/users/1", nil)
		req.Header.Set(HeaderTenantID, "spoofed-admin")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if captured.XTenantID != "tenant-pro" {
			t.Fatalf("expected verified X-Tenant-Id 'tenant-pro', got %q", captured.XTenantID)
		}
	})
}

func TestProxy_TimeoutReturns504(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(250 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer upstream.Close()

	var logBuf bytes.Buffer
	resolver, err := NewStaticResolver(mustParseURL(t, upstream.URL))
	if err != nil {
		t.Fatalf("NewStaticResolver: %v", err)
	}
	handler, err := NewHandler("users", "/api/v1", resolver, NewTransport(40*time.Millisecond), NewBufferPool(0), newTestLogger(&logBuf))
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	r := gin.New()
	r.Any("/api/v1/users/*path", handler)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/users/slow", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("expected 504 Gateway Timeout, got %d (%s)", rec.Code, rec.Body.String())
	}

	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON error body: %v", err)
	}
	if body["error"] != "upstream timeout" {
		t.Fatalf("expected 'upstream timeout', got %q", body["error"])
	}
}

func TestProxy_UnreachableUpstreamReturns502(t *testing.T) {
	upstream := httptest.NewServer(http.NewServeMux())
	closedURL := mustParseURL(t, upstream.URL)
	upstream.Close()

	var logBuf bytes.Buffer
	resolver, err := NewStaticResolver(closedURL)
	if err != nil {
		t.Fatalf("NewStaticResolver: %v", err)
	}
	handler, err := NewHandler("orders", "/api/v1", resolver, NewTransport(2*time.Second), NewBufferPool(0), newTestLogger(&logBuf))
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	r := gin.New()
	r.Any("/api/v1/orders/*path", handler)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/orders/1", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 Bad Gateway, got %d (%s)", rec.Code, rec.Body.String())
	}

	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON error body: %v", err)
	}
	if body["error"] != "bad gateway" {
		t.Fatalf("expected 'bad gateway', got %q", body["error"])
	}
}

func TestProxy_OversizedBodyReturns413(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	var logBuf bytes.Buffer
	resolver, err := NewStaticResolver(mustParseURL(t, upstream.URL))
	if err != nil {
		t.Fatalf("NewStaticResolver: %v", err)
	}
	handler, err := NewHandler("orders", "/api/v1", resolver, NewTransport(2*time.Second), NewBufferPool(0), newTestLogger(&logBuf))
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	r := gin.New()
	r.Use(middleware.BodyLimit(8))
	r.Any("/api/v1/orders", handler)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/orders", strings.NewReader(strings.Repeat("x", 64)))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 Request Entity Too Large, got %d (%s)", rec.Code, rec.Body.String())
	}

	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON error body: %v", err)
	}
	if body["error"] != "request body too large" {
		t.Fatalf("expected 'request body too large', got %q", body["error"])
	}
}

func TestProxy_ResolverErrorReturns502(t *testing.T) {
	var logBuf bytes.Buffer
	handler, err := NewHandler("users", "", failingResolver{err: errors.New("no healthy backends")}, NewTransport(time.Second), NewBufferPool(0), newTestLogger(&logBuf))
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	r := gin.New()
	r.Any("/api/v1/users", handler)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/users", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 Bad Gateway, got %d", rec.Code)
	}
}

func TestBufferPool(t *testing.T) {
	pool := NewBufferPool(0)
	buf := pool.Get()
	if len(buf) != defaultBufferSize {
		t.Fatalf("expected default buffer length %d, got %d", defaultBufferSize, len(buf))
	}
	pool.Put(buf)

	// Undersized slice must be safely ignored without panicking or corrupting the pool.
	pool.Put(make([]byte, 16))
	reused := pool.Get()
	if len(reused) != defaultBufferSize {
		t.Fatalf("expected pooled buffer length %d, got %d", defaultBufferSize, len(reused))
	}
}

