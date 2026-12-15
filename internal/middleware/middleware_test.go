package middleware

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"lintel/internal/auth"
	"lintel/internal/config"
	"lintel/internal/observability"
	"lintel/internal/ratelimit"
)

func init() {
	gin.SetMode(gin.TestMode)
}

func TestContextHelpers(t *testing.T) {
	if id, ok := RequestIDFromContext(nil); ok || id != "" {
		t.Fatalf("expected empty/false for nil context request id, got %q/%v", id, ok)
	}
	if id, ok := TenantIDFromContext(nil); ok || id != "" {
		t.Fatalf("expected empty/false for nil context tenant id, got %q/%v", id, ok)
	}
	if tier, ok := TenantTierFromContext(nil); ok || tier != "" {
		t.Fatalf("expected empty/false for nil context tenant tier, got %q/%v", tier, ok)
	}

	ctx := context.Background()
	if id, ok := RequestIDFromContext(ctx); ok || id != "" {
		t.Fatalf("expected empty/false for missing request id, got %q/%v", id, ok)
	}

	ctx = WithRequestID(ctx, "req-123")
	ctx = WithTenantID(ctx, "tenant-alpha")
	ctx = WithTenantTier(ctx, "free")

	if id, ok := RequestIDFromContext(ctx); !ok || id != "req-123" {
		t.Fatalf("expected req-123/true, got %q/%v", id, ok)
	}
	if id, ok := TenantIDFromContext(ctx); !ok || id != "tenant-alpha" {
		t.Fatalf("expected tenant-alpha/true, got %q/%v", id, ok)
	}
	if tier, ok := TenantTierFromContext(ctx); !ok || tier != "free" {
		t.Fatalf("expected free/true, got %q/%v", tier, ok)
	}
}

func TestRequestID(t *testing.T) {
	t.Run("generates hex id when header missing", func(t *testing.T) {
		var ctxID string
		r := gin.New()
		r.Use(RequestID())
		r.GET("/ping", func(c *gin.Context) {
			ctxID, _ = RequestIDFromContext(c.Request.Context())
			c.Status(http.StatusOK)
		})

		req := httptest.NewRequest(http.MethodGet, "/ping", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		gotHeader := rec.Header().Get(HeaderRequestID)
		if len(gotHeader) != 32 {
			t.Fatalf("expected 32-char hex request id, got %q (len %d)", gotHeader, len(gotHeader))
		}
		if _, err := hex.DecodeString(gotHeader); err != nil {
			t.Fatalf("expected valid hex request id, got %q: %v", gotHeader, err)
		}
		if ctxID != gotHeader {
			t.Fatalf("expected context request id %q to match header %q", ctxID, gotHeader)
		}
	})

	t.Run("preserves valid inbound id", func(t *testing.T) {
		var ctxID string
		r := gin.New()
		r.Use(RequestID())
		r.GET("/ping", func(c *gin.Context) {
			ctxID, _ = RequestIDFromContext(c.Request.Context())
			c.Status(http.StatusOK)
		})

		req := httptest.NewRequest(http.MethodGet, "/ping", nil)
		req.Header.Set(HeaderRequestID, "trace-abc-123")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if got := rec.Header().Get(HeaderRequestID); got != "trace-abc-123" {
			t.Fatalf("expected preserved request id 'trace-abc-123', got %q", got)
		}
		if ctxID != "trace-abc-123" {
			t.Fatalf("expected context request id 'trace-abc-123', got %q", ctxID)
		}
	})

	t.Run("rejects unsafe or oversized inbound ids", func(t *testing.T) {
		unsafeIDs := []string{
			"bad id with spaces",
			"bad\nid",
			"bad\rid",
			"bad\x00id",
			strings.Repeat("a", maxRequestIDLength+1),
		}

		for _, unsafe := range unsafeIDs {
			r := gin.New()
			r.Use(RequestID())
			r.GET("/ping", func(c *gin.Context) {
				c.Status(http.StatusOK)
			})

			req := httptest.NewRequest(http.MethodGet, "/ping", nil)
			req.Header.Set(HeaderRequestID, unsafe)
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)

			got := rec.Header().Get(HeaderRequestID)
			if got == unsafe || len(got) != 32 {
				t.Fatalf("expected unsafe request id %q to be replaced with 32-char hex, got %q", unsafe, got)
			}
		}
	})
}

func TestBodyLimit(t *testing.T) {
	handlerCalls := 0
	r := gin.New()
	r.Use(BodyLimit(8))
	r.POST("/upload", func(c *gin.Context) {
		handlerCalls++
		_, err := io.ReadAll(c.Request.Body)
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				c.Status(http.StatusRequestEntityTooLarge)
				return
			}
			c.Status(http.StatusBadRequest)
			return
		}
		c.Status(http.StatusOK)
	})

	t.Run("allows body within limit", func(t *testing.T) {
		handlerCalls = 0
		req := httptest.NewRequest(http.MethodPost, "/upload", strings.NewReader("12345678"))
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 for exact limit body, got %d", rec.Code)
		}
		if handlerCalls != 1 {
			t.Fatalf("expected handler to be called once, got %d", handlerCalls)
		}
	})

	t.Run("rejects declared oversized content length before handler", func(t *testing.T) {
		handlerCalls = 0
		req := httptest.NewRequest(http.MethodPost, "/upload", strings.NewReader("123456789"))
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("expected 413 for oversized body, got %d", rec.Code)
		}
		if handlerCalls != 0 {
			t.Fatalf("expected handler not to run for declared oversized body, got %d calls", handlerCalls)
		}
	})

	t.Run("rejects chunked oversized body via MaxBytesReader", func(t *testing.T) {
		handlerCalls = 0
		req := httptest.NewRequest(http.MethodPost, "/upload", strings.NewReader("123456789"))
		req.ContentLength = -1
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("expected 413 for oversized chunked body, got %d", rec.Code)
		}
		if handlerCalls != 1 {
			t.Fatalf("expected handler to read unknown-length body, got %d calls", handlerCalls)
		}
	})
}

func TestAccessLogger(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))

	r := gin.New()
	r.Use(RequestID())
	r.Use(AccessLogger(logger))
	r.GET("/api/v1/users/:id", func(c *gin.Context) {
		c.Request = c.Request.WithContext(WithTenantID(c.Request.Context(), "tenant-beta"))
		c.Status(http.StatusCreated)
	})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/users/42", nil)
	req.Header.Set(HeaderRequestID, "req-log-test")
	req.Header.Set("X-API-Key", "super-secret-key")
	req.Header.Set("Authorization", "Bearer top-secret-token")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	rawLog := buf.String()
	if strings.Contains(rawLog, "super-secret-key") || strings.Contains(rawLog, "top-secret-token") {
		t.Fatalf("access log leaked sensitive headers: %s", rawLog)
	}

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("expected valid JSON log line, got error: %v (%s)", err, rawLog)
	}

	if entry["request_id"] != "req-log-test" {
		t.Fatalf("expected request_id 'req-log-test', got %v", entry["request_id"])
	}
	if entry["tenant_id"] != "tenant-beta" {
		t.Fatalf("expected tenant_id 'tenant-beta', got %v", entry["tenant_id"])
	}
	if entry["method"] != http.MethodGet {
		t.Fatalf("expected method GET, got %v", entry["method"])
	}
	if entry["route"] != "/api/v1/users/:id" {
		t.Fatalf("expected route '/api/v1/users/:id', got %v", entry["route"])
	}
	if entry["path"] != "/api/v1/users/42" {
		t.Fatalf("expected path '/api/v1/users/42', got %v", entry["path"])
	}
	if entry["status"] != float64(http.StatusCreated) {
		t.Fatalf("expected status 201, got %v", entry["status"])
	}
	if _, ok := entry["duration_ms"].(float64); !ok {
		t.Fatalf("expected numeric duration_ms, got %T (%v)", entry["duration_ms"], entry["duration_ms"])
	}
}

func TestRecovery(t *testing.T) {
	t.Run("recovers panic without leaking details", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))

		r := gin.New()
		r.Use(RequestID())
		r.Use(Recovery(logger))
		r.GET("/boom", func(c *gin.Context) {
			panic("sensitive internal boom")
		})

		req := httptest.NewRequest(http.MethodGet, "/boom", nil)
		req.Header.Set(HeaderRequestID, "req-panic-1")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rec.Code)
		}
		if strings.Contains(rec.Body.String(), "sensitive internal boom") {
			t.Fatalf("response leaked panic message: %s", rec.Body.String())
		}

		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("expected JSON error body: %v", err)
		}
		if body["error"] != "internal server error" {
			t.Fatalf("expected generic error message, got %q", body["error"])
		}

		var logEntry map[string]any
		if err := json.Unmarshal(buf.Bytes(), &logEntry); err != nil {
			t.Fatalf("expected JSON error log: %v", err)
		}
		if logEntry["request_id"] != "req-panic-1" {
			t.Fatalf("expected request_id 'req-panic-1' in panic log, got %v", logEntry["request_id"])
		}
		if logEntry["panic"] != "sensitive internal boom" {
			t.Fatalf("expected panic value in log, got %v", logEntry["panic"])
		}
		if stack, ok := logEntry["stack"].(string); !ok || stack == "" {
			t.Fatalf("expected non-empty stack trace in panic log, got %v", logEntry["stack"])
		}
	})

	t.Run("re-panics http.ErrAbortHandler", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))

		r := gin.New()
		r.Use(Recovery(logger))
		r.GET("/abort", func(c *gin.Context) {
			panic(http.ErrAbortHandler)
		})

		defer func() {
			rec := recover()
			err, ok := rec.(error)
			if !ok || !errors.Is(err, http.ErrAbortHandler) {
				t.Fatalf("expected http.ErrAbortHandler to be re-panicked, got %v", rec)
			}
		}()

		req := httptest.NewRequest(http.MethodGet, "/abort", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		t.Fatal("expected ServeHTTP to panic with http.ErrAbortHandler")
	})
}

type failingAuthStore struct {
	err error
}

func (f failingAuthStore) Resolve(_ string) (auth.Tenant, error) {
	return auth.Tenant{}, f.err
}

type stubLimiter struct {
	calls    int
	lastID   string
	lastTier string
	decision ratelimit.Decision
	err      error
}

func (s *stubLimiter) Allow(_ context.Context, tenantID, tier string) (ratelimit.Decision, error) {
	s.calls++
	s.lastID = tenantID
	s.lastTier = tier
	return s.decision, s.err
}

func TestAuthMiddleware(t *testing.T) {
	store, err := auth.NewStaticStore([]config.TenantConfig{
		{
			ID:           "tenant-alpha",
			Tier:         "free",
			APIKeySHA256: auth.HashAPIKey("dev-free-key"),
		},
	})
	if err != nil {
		t.Fatalf("NewStaticStore: %v", err)
	}

	t.Run("missing api key returns 401", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))

		called := false
		r := gin.New()
		r.Use(RequestID(), Auth(store, logger))
		r.GET("/data", func(c *gin.Context) {
			called = true
			c.Status(http.StatusOK)
		})

		req := httptest.NewRequest(http.MethodGet, "/data", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if called {
			t.Fatal("downstream handler should not run on missing key")
		}
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401, got %d", rec.Code)
		}
		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body["error"] != "missing api key" {
			t.Fatalf("unexpected body: %s (%v)", rec.Body.String(), err)
		}
	})

	t.Run("invalid api key returns 401", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))

		r := gin.New()
		r.Use(RequestID(), Auth(store, logger))
		r.GET("/data", func(c *gin.Context) {
			c.Status(http.StatusOK)
		})

		req := httptest.NewRequest(http.MethodGet, "/data", nil)
		req.Header.Set(HeaderAPIKey, "wrong-secret")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401, got %d", rec.Code)
		}
		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body["error"] != "invalid api key" {
			t.Fatalf("unexpected body: %s (%v)", rec.Body.String(), err)
		}
	})

	t.Run("unexpected store error returns 500 without leaking api key", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))

		r := gin.New()
		r.Use(RequestID(), Auth(failingAuthStore{err: errors.New("backend unavailable")}, logger))
		r.GET("/data", func(c *gin.Context) {
			c.Status(http.StatusOK)
		})

		req := httptest.NewRequest(http.MethodGet, "/data", nil)
		req.Header.Set(HeaderAPIKey, "top-secret-caller-key")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rec.Code)
		}
		if strings.Contains(buf.String(), "top-secret-caller-key") {
			t.Fatalf("error log leaked raw API key: %s", buf.String())
		}
		if !strings.Contains(buf.String(), "backend unavailable") {
			t.Fatalf("expected backend error in log, got %s", buf.String())
		}
	})

	t.Run("valid api key populates context and logs tenant_id without key", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))

		var gotID, gotTier string
		r := gin.New()
		r.Use(RequestID(), AccessLogger(logger), Auth(store, logger))
		r.GET("/data", func(c *gin.Context) {
			gotID, _ = TenantIDFromContext(c.Request.Context())
			gotTier, _ = TenantTierFromContext(c.Request.Context())
			c.Status(http.StatusOK)
		})

		req := httptest.NewRequest(http.MethodGet, "/data", nil)
		req.Header.Set(HeaderAPIKey, "dev-free-key")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if gotID != "tenant-alpha" || gotTier != "free" {
			t.Fatalf("expected tenant-alpha/free in context, got %q/%q", gotID, gotTier)
		}
		if strings.Contains(buf.String(), "dev-free-key") {
			t.Fatalf("access log leaked API key: %s", buf.String())
		}
		if !strings.Contains(buf.String(), `"tenant_id":"tenant-alpha"`) {
			t.Fatalf("expected tenant_id in access log, got %s", buf.String())
		}
	})
}

func TestRateLimitMiddleware(t *testing.T) {
	t.Run("allowed decision sets quota headers and continues", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))
		lim := &stubLimiter{
			decision: ratelimit.Decision{Allowed: true, Limit: 5, Remaining: 4},
		}

		called := false
		r := gin.New()
		r.Use(func(c *gin.Context) {
			ctx := WithTenantID(c.Request.Context(), "tenant-alpha")
			ctx = WithTenantTier(ctx, "free")
			c.Request = c.Request.WithContext(ctx)
			c.Next()
		})
		rejected := false
		r.Use(RateLimit(lim, logger, func(_, _ string) {
			rejected = true
		}))
		r.GET("/data", func(c *gin.Context) {
			called = true
			c.Status(http.StatusOK)
		})

		req := httptest.NewRequest(http.MethodGet, "/data", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rejected {
			t.Fatal("onReject must not fire on allowed request")
		}

		if !called || rec.Code != http.StatusOK {
			t.Fatalf("expected handler execution and 200, got called=%v status=%d", called, rec.Code)
		}
		if rec.Header().Get(HeaderRateLimitLimit) != "5" {
			t.Fatalf("expected X-RateLimit-Limit 5, got %q", rec.Header().Get(HeaderRateLimitLimit))
		}
		if rec.Header().Get(HeaderRateLimitRemaining) != "4" {
			t.Fatalf("expected X-RateLimit-Remaining 4, got %q", rec.Header().Get(HeaderRateLimitRemaining))
		}
		if rec.Header().Get(HeaderRetryAfter) != "" {
			t.Fatalf("expected empty Retry-After on allowed request, got %q", rec.Header().Get(HeaderRetryAfter))
		}
	})

	t.Run("denied decision rounds Retry-After up and aborts with 429", func(t *testing.T) {
		cases := []struct {
			name       string
			retryAfter time.Duration
			wantHeader string
		}{
			{name: "sub-second rounds up to 1", retryAfter: 250 * time.Millisecond, wantHeader: "1"},
			{name: "1.5s rounds up to 2", retryAfter: 1500 * time.Millisecond, wantHeader: "2"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var buf bytes.Buffer
				logger := slog.New(slog.NewJSONHandler(&buf, nil))
				lim := &stubLimiter{
					decision: ratelimit.Decision{Allowed: false, Limit: 5, Remaining: 0, RetryAfter: tc.retryAfter},
				}

				var rejectedTier, rejectedTenant string
				called := false
				r := gin.New()
				r.Use(func(c *gin.Context) {
					ctx := WithTenantID(c.Request.Context(), "tenant-alpha")
					ctx = WithTenantTier(ctx, "free")
					c.Request = c.Request.WithContext(ctx)
					c.Next()
				})
				r.Use(RateLimit(lim, logger, func(tier, tenantID string) {
					rejectedTier = tier
					rejectedTenant = tenantID
				}))
				r.GET("/data", func(c *gin.Context) {
					called = true
					c.Status(http.StatusOK)
				})

				req := httptest.NewRequest(http.MethodGet, "/data", nil)
				rec := httptest.NewRecorder()
				r.ServeHTTP(rec, req)

				if called {
					t.Fatal("downstream handler should not run on 429")
				}
				if rejectedTier != "free" || rejectedTenant != "tenant-alpha" {
					t.Fatalf("expected onReject('free', 'tenant-alpha'), got (%q, %q)", rejectedTier, rejectedTenant)
				}
				if rec.Code != http.StatusTooManyRequests {
					t.Fatalf("expected 429, got %d", rec.Code)
				}
				if rec.Header().Get(HeaderRateLimitLimit) != "5" || rec.Header().Get(HeaderRateLimitRemaining) != "0" {
					t.Fatalf("unexpected quota headers: limit=%q rem=%q", rec.Header().Get(HeaderRateLimitLimit), rec.Header().Get(HeaderRateLimitRemaining))
				}
				if rec.Header().Get(HeaderRetryAfter) != tc.wantHeader {
					t.Fatalf("expected Retry-After %q, got %q", tc.wantHeader, rec.Header().Get(HeaderRetryAfter))
				}
			})
		}
	})

	t.Run("missing tenant context returns 500", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))
		lim := &stubLimiter{}

		r := gin.New()
		r.Use(RateLimit(lim, logger, nil))
		r.GET("/data", func(c *gin.Context) {
			c.Status(http.StatusOK)
		})

		req := httptest.NewRequest(http.MethodGet, "/data", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rec.Code)
		}
		if lim.calls != 0 {
			t.Fatalf("expected limiter not to be called without tenant context, got %d calls", lim.calls)
		}
	})

	t.Run("limiter error returns 500 and logs", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))
		lim := &stubLimiter{err: errors.New("limiter broken")}

		r := gin.New()
		r.Use(func(c *gin.Context) {
			ctx := WithTenantID(c.Request.Context(), "tenant-alpha")
			ctx = WithTenantTier(ctx, "free")
			c.Request = c.Request.WithContext(ctx)
			c.Next()
		})
		r.Use(RateLimit(lim, logger, nil))
		r.GET("/data", func(c *gin.Context) {
			c.Status(http.StatusOK)
		})

		req := httptest.NewRequest(http.MethodGet, "/data", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rec.Code)
		}
		if !strings.Contains(buf.String(), "limiter broken") {
			t.Fatalf("expected limiter error logged, got %s", buf.String())
		}
	})
}

func TestAuthBeforeRateLimit(t *testing.T) {
	store, err := auth.NewStaticStore([]config.TenantConfig{
		{
			ID:           "tenant-alpha",
			Tier:         "free",
			APIKeySHA256: auth.HashAPIKey("dev-free-key"),
		},
	})
	if err != nil {
		t.Fatalf("NewStaticStore: %v", err)
	}

	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	lim := &stubLimiter{
		decision: ratelimit.Decision{Allowed: true, Limit: 5, Remaining: 4},
	}

	r := gin.New()
	r.Use(RequestID(), Auth(store, logger), RateLimit(lim, logger, nil))
	r.GET("/data", func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	// Missing and invalid keys must abort at Auth without touching RateLimit.
	for _, key := range []string{"", "bad-key"} {
		req := httptest.NewRequest(http.MethodGet, "/data", nil)
		if key != "" {
			req.Header.Set(HeaderAPIKey, key)
		}
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 for key %q, got %d", key, rec.Code)
		}
	}
	if lim.calls != 0 {
		t.Fatalf("expected 0 limiter calls for unauthenticated traffic, got %d", lim.calls)
	}

	// Valid key passes Auth and invokes RateLimit with resolved tenant & tier.
	req := httptest.NewRequest(http.MethodGet, "/data", nil)
	req.Header.Set(HeaderAPIKey, "dev-free-key")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if lim.calls != 1 || lim.lastID != "tenant-alpha" || lim.lastTier != "free" {
		t.Fatalf("unexpected limiter call state: %+v", lim)
	}
}

func TestMetricsMiddleware(t *testing.T) {
	m := observability.NewMetrics(true)
	r := gin.New()
	r.Use(Metrics(m))
	r.GET("/api/v1/users/:id", func(c *gin.Context) {
		c.Request = c.Request.WithContext(WithTenantID(c.Request.Context(), "tenant-beta"))
		c.Status(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/users/42", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	var buf bytes.Buffer
	if err := m.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	out := buf.String()

	if !strings.Contains(out, `lintel_http_requests_total{method="GET",route="/api/v1/users/:id",status="200",tenant="tenant-beta"} 1`) {
		t.Fatalf("expected recorded request metric in:\n%s", out)
	}
	if !strings.Contains(out, `lintel_http_request_duration_seconds_count{route="/api/v1/users/:id"} 1`) {
		t.Fatalf("expected recorded duration histogram in:\n%s", out)
	}
}

