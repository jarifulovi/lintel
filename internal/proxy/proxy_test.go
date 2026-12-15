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
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"lintel/internal/circuitbreaker"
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

func TestProxy_CircuitBreakerTripsAndRecovers(t *testing.T) {
	var statusCode atomic.Int32
	statusCode.Store(http.StatusInternalServerError)
	var upstreamHits atomic.Int64

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(int(statusCode.Load()))
	}))
	defer upstream.Close()

	cb, err := circuitbreaker.New("orders", circuitbreaker.Config{
		FailureThreshold:  3,
		Cooldown:          50 * time.Millisecond,
		HalfOpenMaxProbes: 1,
	}, nil)
	if err != nil {
		t.Fatalf("circuitbreaker.New: %v", err)
	}

	rt, err := NewBreakerTransport(NewTransport(2*time.Second), cb)
	if err != nil {
		t.Fatalf("NewBreakerTransport: %v", err)
	}

	var logBuf bytes.Buffer
	resolver, err := NewStaticResolver(mustParseURL(t, upstream.URL))
	if err != nil {
		t.Fatalf("NewStaticResolver: %v", err)
	}
	handler, err := NewHandler("orders", "/api/v1", resolver, rt, NewBufferPool(0), newTestLogger(&logBuf))
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	r := gin.New()
	r.Any("/api/v1/orders/*path", handler)

	// 3 consecutive 500s trip the breaker.
	for i := range 3 {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/orders/1", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("request %d: expected 500, got %d", i+1, rec.Code)
		}
	}
	if cb.State() != circuitbreaker.StateOpen {
		t.Fatalf("expected StateOpen after 3 failures, got %s", cb.State())
	}

	// 4th request must fail fast with 503 without touching upstream.
	hitsBeforeOpen := upstreamHits.Load()
	reqOpen := httptest.NewRequest(http.MethodGet, "/api/v1/orders/1", nil)
	recOpen := httptest.NewRecorder()
	r.ServeHTTP(recOpen, reqOpen)
	if recOpen.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 while breaker open, got %d (%s)", recOpen.Code, recOpen.Body.String())
	}
	if upstreamHits.Load() != hitsBeforeOpen {
		t.Fatalf("expected upstream not to be called while open (hits %d != %d)", upstreamHits.Load(), hitsBeforeOpen)
	}

	// Cooldown expires, probe still receives 500 -> trips back to Open.
	time.Sleep(60 * time.Millisecond)
	probeFailReq := httptest.NewRequest(http.MethodGet, "/api/v1/orders/1", nil)
	probeFailRec := httptest.NewRecorder()
	r.ServeHTTP(probeFailRec, probeFailReq)
	if probeFailRec.Code != http.StatusInternalServerError {
		t.Fatalf("expected failing probe to return 500, got %d", probeFailRec.Code)
	}
	if cb.State() != circuitbreaker.StateOpen {
		t.Fatalf("expected StateOpen after failed probe, got %s", cb.State())
	}

	hitsAfterFailedProbe := upstreamHits.Load()
	rejectedAgainReq := httptest.NewRequest(http.MethodGet, "/api/v1/orders/1", nil)
	rejectedAgainRec := httptest.NewRecorder()
	r.ServeHTTP(rejectedAgainRec, rejectedAgainReq)
	if rejectedAgainRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 after failed probe, got %d", rejectedAgainRec.Code)
	}
	if upstreamHits.Load() != hitsAfterFailedProbe {
		t.Fatal("expected upstream not to be called after failed probe reopened breaker")
	}

	// Second cooldown expires with healthy upstream -> Half-Open probe closes breaker.
	statusCode.Store(http.StatusOK)
	time.Sleep(60 * time.Millisecond)

	probeOKReq := httptest.NewRequest(http.MethodGet, "/api/v1/orders/1", nil)
	probeOKRec := httptest.NewRecorder()
	r.ServeHTTP(probeOKRec, probeOKReq)
	if probeOKRec.Code != http.StatusOK {
		t.Fatalf("expected healthy probe 200, got %d", probeOKRec.Code)
	}
	if cb.State() != circuitbreaker.StateClosed {
		t.Fatalf("expected StateClosed after recovery probe, got %s", cb.State())
	}
}

func TestProxy_CircuitBreakerIgnores4xx(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/missing") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer upstream.Close()

	cb, err := circuitbreaker.New("users", circuitbreaker.Config{
		FailureThreshold:  2,
		Cooldown:          time.Second,
		HalfOpenMaxProbes: 1,
	}, nil)
	if err != nil {
		t.Fatalf("circuitbreaker.New: %v", err)
	}

	rt, err := NewBreakerTransport(NewTransport(2*time.Second), cb)
	if err != nil {
		t.Fatalf("NewBreakerTransport: %v", err)
	}

	var logBuf bytes.Buffer
	resolver, err := NewStaticResolver(mustParseURL(t, upstream.URL))
	if err != nil {
		t.Fatalf("NewStaticResolver: %v", err)
	}
	handler, err := NewHandler("users", "/api/v1", resolver, rt, NewBufferPool(0), newTestLogger(&logBuf))
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	r := gin.New()
	r.Any("/api/v1/users/*path", handler)

	for i := range 10 {
		path := "/api/v1/users/bad"
		wantCode := http.StatusBadRequest
		if i%2 == 0 {
			path = "/api/v1/users/missing"
			wantCode = http.StatusNotFound
		}
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != wantCode {
			t.Fatalf("request %d: expected %d, got %d", i, wantCode, rec.Code)
		}
	}

	if cb.State() != circuitbreaker.StateClosed {
		t.Fatalf("expected breaker to remain Closed after 4xx responses, got %s", cb.State())
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestProxy_CircuitBreakerIgnoresClientCancelAnd413(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	cb, err := circuitbreaker.New("orders", circuitbreaker.Config{
		FailureThreshold:  2,
		Cooldown:          time.Second,
		HalfOpenMaxProbes: 1,
	}, nil)
	if err != nil {
		t.Fatalf("circuitbreaker.New: %v", err)
	}

	rt, err := NewBreakerTransport(NewTransport(2*time.Second), cb)
	if err != nil {
		t.Fatalf("NewBreakerTransport: %v", err)
	}

	var logBuf bytes.Buffer
	resolver, err := NewStaticResolver(mustParseURL(t, upstream.URL))
	if err != nil {
		t.Fatalf("NewStaticResolver: %v", err)
	}
	handler, err := NewHandler("orders", "/api/v1", resolver, rt, NewBufferPool(0), newTestLogger(&logBuf))
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	r := gin.New()
	r.Use(middleware.BodyLimit(8))
	r.Any("/api/v1/orders", handler)

	// 4 oversized unknown-length payloads returning 413 through ReverseProxy must not trip the breaker.
	for range 4 {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/orders", strings.NewReader(strings.Repeat("x", 64)))
		req.ContentLength = -1
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("expected 413, got %d", rec.Code)
		}
	}

	// 4 pre-canceled RoundTrip requests must not trip the breaker.
	for range 4 {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, upstream.URL+"/orders", nil)
		if err != nil {
			t.Fatalf("NewRequestWithContext: %v", err)
		}
		if _, err := rt.RoundTrip(req); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	}

	// Simulate http.Transport tearing down a connection (returning io.EOF) when req.Context() is canceled mid-flight.
	siblingRT, err := NewBreakerTransport(roundTripperFunc(func(_ *http.Request) (*http.Response, error) {
		return nil, io.EOF
	}), cb)
	if err != nil {
		t.Fatalf("NewBreakerTransport siblingRT: %v", err)
	}
	for range 4 {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, upstream.URL+"/users/42", nil)
		if err != nil {
			t.Fatalf("NewRequestWithContext: %v", err)
		}
		if _, err := siblingRT.RoundTrip(req); !errors.Is(err, io.EOF) {
			t.Fatalf("expected io.EOF, got %v", err)
		}
	}

	if cb.State() != circuitbreaker.StateClosed {
		t.Fatalf("expected breaker to remain Closed after 413s, client cancels, and sibling aborts, got %s", cb.State())
	}
}

