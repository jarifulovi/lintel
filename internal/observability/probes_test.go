package observability

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
)

func init() {
	gin.SetMode(gin.TestMode)
}

func TestNewLogger_JSONOutput(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(&buf, slog.LevelInfo)

	logger.Debug("ignored debug message")
	logger.Info("gateway started", slog.String("addr", ":8080"), slog.Int("workers", 4))

	lines := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
	if len(lines) != 1 {
		t.Fatalf("expected 1 log line (debug filtered), got %d: %s", len(lines), buf.String())
	}

	var payload map[string]any
	if err := json.Unmarshal(lines[0], &payload); err != nil {
		t.Fatalf("expected valid JSON log output, got error: %v", err)
	}

	if payload["level"] != "INFO" {
		t.Fatalf("expected level INFO, got %v", payload["level"])
	}
	if payload["msg"] != "gateway started" {
		t.Fatalf("expected msg 'gateway started', got %v", payload["msg"])
	}
	if payload["addr"] != ":8080" {
		t.Fatalf("expected addr ':8080', got %v", payload["addr"])
	}
	if payload["workers"] != float64(4) {
		t.Fatalf("expected workers 4, got %v", payload["workers"])
	}
}

func TestHealthzHandler(t *testing.T) {
	r := gin.New()
	r.GET("/healthz", HealthzHandler())

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}

	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}
	if body["status"] != "ok" {
		t.Fatalf("expected status 'ok', got %q", body["status"])
	}
}

func TestReadyzHandler_Transitions(t *testing.T) {
	readiness := NewReadiness(true)

	r := gin.New()
	r.GET("/readyz", ReadyzHandler(readiness))
	r.GET("/readyz-nil", ReadyzHandler(nil))

	assertReadyz := func(path string, expectedCode int, expectedStatus string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != expectedCode {
			t.Fatalf("%s: expected status %d, got %d", path, expectedCode, rec.Code)
		}

		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s: invalid JSON response: %v", path, err)
		}
		if body["status"] != expectedStatus {
			t.Fatalf("%s: expected body status %q, got %q", path, expectedStatus, body["status"])
		}
	}

	assertReadyz("/readyz", http.StatusOK, "ready")

	readiness.SetReady(false)
	assertReadyz("/readyz", http.StatusServiceUnavailable, "not_ready")

	readiness.SetReady(true)
	assertReadyz("/readyz", http.StatusOK, "ready")

	assertReadyz("/readyz-nil", http.StatusServiceUnavailable, "not_ready")
}

func TestReadiness_ConcurrentAccess(t *testing.T) {
	readiness := NewReadiness(false)

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 200 {
				readiness.SetReady((id+j)%2 == 0)
				_ = readiness.IsReady()
			}
		}(i)
	}
	wg.Wait()
}

