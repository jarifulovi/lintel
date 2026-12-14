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

	"github.com/gin-gonic/gin"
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

	ctx := context.Background()
	if id, ok := RequestIDFromContext(ctx); ok || id != "" {
		t.Fatalf("expected empty/false for missing request id, got %q/%v", id, ok)
	}

	ctx = WithRequestID(ctx, "req-123")
	ctx = WithTenantID(ctx, "tenant-alpha")

	if id, ok := RequestIDFromContext(ctx); !ok || id != "req-123" {
		t.Fatalf("expected req-123/true, got %q/%v", id, ok)
	}
	if id, ok := TenantIDFromContext(ctx); !ok || id != "tenant-alpha" {
		t.Fatalf("expected tenant-alpha/true, got %q/%v", id, ok)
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
	r := gin.New()
	r.Use(BodyLimit(8))
	r.POST("/upload", func(c *gin.Context) {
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
		req := httptest.NewRequest(http.MethodPost, "/upload", strings.NewReader("12345678"))
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 for exact limit body, got %d", rec.Code)
		}
	})

	t.Run("rejects body exceeding limit", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/upload", strings.NewReader("123456789"))
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("expected 413 for oversized body, got %d", rec.Code)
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

