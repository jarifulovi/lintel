package observability

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestMetrics_PrometheusFormat(t *testing.T) {
	m := NewMetrics(false)
	m.RecordHTTPRequest("GET", "/api/v1/users", 200, "tenant-alpha", 4*time.Millisecond)
	m.RecordHTTPRequest("GET", "/api/v1/users", 200, "tenant-beta", 20*time.Millisecond)
	m.RecordRateLimitRejection("free", "tenant-alpha")
	m.SetBreakerState("orders", 1)
	m.RecordBreakerTransition("orders", "closed", "open")

	var buf bytes.Buffer
	if err := m.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	out := buf.String()

	expectedLines := []string{
		"# HELP lintel_http_requests_total",
		"# TYPE lintel_http_requests_total counter",
		`lintel_http_requests_total{method="GET",route="/api/v1/users",status="200"} 2`,
		"# TYPE lintel_http_request_duration_seconds histogram",
		`lintel_http_request_duration_seconds_bucket{route="/api/v1/users",le="0.001"} 0`,
		`lintel_http_request_duration_seconds_bucket{route="/api/v1/users",le="0.005"} 1`,
		`lintel_http_request_duration_seconds_bucket{route="/api/v1/users",le="0.025"} 2`,
		`lintel_http_request_duration_seconds_bucket{route="/api/v1/users",le="+Inf"} 2`,
		`lintel_http_request_duration_seconds_sum{route="/api/v1/users"} 0.024`,
		`lintel_http_request_duration_seconds_count{route="/api/v1/users"} 2`,
		`lintel_rate_limit_rejected_total{tier="free"} 1`,
		`lintel_circuit_breaker_state{upstream="orders"} 1`,
		`lintel_circuit_breaker_transitions_total{upstream="orders",from="closed",to="open"} 1`,
	}

	for _, want := range expectedLines {
		if !strings.Contains(out, want) {
			t.Fatalf("expected Prometheus output to contain %q\nfull output:\n%s", want, out)
		}
	}
}

func TestMetrics_TenantLabelCardinalityToggle(t *testing.T) {
	t.Run("omits tenant label when disabled", func(t *testing.T) {
		m := NewMetrics(false)
		m.RecordHTTPRequest("GET", "/api/v1/users", 200, "tenant-alpha", time.Millisecond)
		m.RecordRateLimitRejection("free", "tenant-alpha")

		var buf bytes.Buffer
		if err := m.WritePrometheus(&buf); err != nil {
			t.Fatalf("WritePrometheus: %v", err)
		}
		if strings.Contains(buf.String(), "tenant=") {
			t.Fatalf("expected no tenant label when disabled, got:\n%s", buf.String())
		}
	})

	t.Run("includes tenant label and anonymous fallback when enabled", func(t *testing.T) {
		m := NewMetrics(true)
		m.RecordHTTPRequest("GET", "/api/v1/users", 200, "tenant-alpha", time.Millisecond)
		m.RecordHTTPRequest("GET", "/api/v1/users", 401, "", time.Millisecond)
		m.RecordRateLimitRejection("free", "tenant-alpha")

		var buf bytes.Buffer
		if err := m.WritePrometheus(&buf); err != nil {
			t.Fatalf("WritePrometheus: %v", err)
		}
		out := buf.String()

		if !strings.Contains(out, `tenant="tenant-alpha"`) {
			t.Fatalf("expected tenant-alpha label in output:\n%s", out)
		}
		if !strings.Contains(out, `tenant="anonymous"`) {
			t.Fatalf("expected anonymous label for unauthenticated request:\n%s", out)
		}
	})
}

func TestMetrics_LabelEscaping(t *testing.T) {
	m := NewMetrics(false)
	m.RecordHTTPRequest("GET", "/api/v1/a\"b\\c\nd", 200, "", time.Millisecond)

	var buf bytes.Buffer
	if err := m.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	out := buf.String()
	want := `lintel_http_requests_total{method="GET",route="/api/v1/a\"b\\c\nd",status="200"} 1`
	if !strings.Contains(out, want) {
		t.Fatalf("expected properly escaped label %q\nfull output:\n%s", want, out)
	}
}

func TestMetrics_Handler(t *testing.T) {
	m := NewMetrics(false)
	m.SetBreakerState("users", 0)

	r := gin.New()
	r.GET("/metrics", MetricsHandler(m))
	r.GET("/metrics-nil", MetricsHandler(nil))

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != PrometheusContentType {
		t.Fatalf("expected Content-Type %q, got %q", PrometheusContentType, got)
	}
	if !strings.Contains(rec.Body.String(), `lintel_circuit_breaker_state{upstream="users"} 0`) {
		t.Fatalf("unexpected /metrics body:\n%s", rec.Body.String())
	}

	nilReq := httptest.NewRequest(http.MethodGet, "/metrics-nil", nil)
	nilRec := httptest.NewRecorder()
	r.ServeHTTP(nilRec, nilReq)
	if nilRec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 for nil metrics, got %d", nilRec.Code)
	}
}

func TestMetrics_ConcurrentAccess(t *testing.T) {
	m := NewMetrics(true)

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := range 200 {
				m.RecordHTTPRequest("GET", "/api/v1/users", 200, "tenant-alpha", time.Millisecond)
				if j%10 == 0 {
					m.RecordRateLimitRejection("free", "tenant-alpha")
					m.SetBreakerState("orders", (worker+j)%3)
				}
				if j%50 == 0 {
					var buf bytes.Buffer
					if err := m.WritePrometheus(&buf); err != nil {
						t.Errorf("WritePrometheus: %v", err)
					}
				}
			}
		}(i)
	}
	wg.Wait()
}

func BenchmarkMetrics_RecordHTTPRequest(b *testing.B) {
	m := NewMetrics(false)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.RecordHTTPRequest("GET", "/api/v1/users", 200, "tenant-alpha", 2*time.Millisecond)
	}
}

func BenchmarkMetrics_ParallelRecordHTTPRequest(b *testing.B) {
	m := NewMetrics(false)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			m.RecordHTTPRequest("GET", "/api/v1/users", 200, "tenant-alpha", 2*time.Millisecond)
		}
	})
}
