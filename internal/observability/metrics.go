package observability

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
)

// PrometheusContentType is the standard Prometheus 0.0.4 text exposition media type.
const PrometheusContentType = "text/plain; version=0.0.4; charset=utf-8"

var defaultLatencyBuckets = []float64{
	0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5,
}

type httpRequestKey struct {
	method string
	route  string
	status int
	tenant string
}

type rateLimitKey struct {
	tier   string
	tenant string
}

type breakerTransitionKey struct {
	upstream string
	from     string
	to       string
}

type latencyHistogram struct {
	mu      sync.Mutex
	buckets []uint64
	count   uint64
	sumSec  float64
}

type histogramSnapshot struct {
	route   string
	buckets []uint64
	count   uint64
	sumSec  float64
}

func newLatencyHistogram() *latencyHistogram {
	return &latencyHistogram{
		buckets: make([]uint64, len(defaultLatencyBuckets)),
	}
}

func (h *latencyHistogram) observe(sec float64) {
	if sec < 0 {
		sec = 0
	}
	h.mu.Lock()
	h.count++
	h.sumSec += sec
	for i, bound := range defaultLatencyBuckets {
		if sec <= bound {
			h.buckets[i]++
			break
		}
	}
	h.mu.Unlock()
}

func (h *latencyHistogram) snapshot(route string) histogramSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()

	cumulative := make([]uint64, len(h.buckets))
	var running uint64
	for i, v := range h.buckets {
		running += v
		cumulative[i] = running
	}

	return histogramSnapshot{
		route:   route,
		buckets: cumulative,
		count:   h.count,
		sumSec:  h.sumSec,
	}
}

// Metrics collects gateway counters, gauges, and latency histograms in memory without external SDKs.
type Metrics struct {
	includeTenantLabel bool

	mu                  sync.RWMutex
	httpRequests        map[httpRequestKey]*atomic.Uint64
	httpDurations       map[string]*latencyHistogram
	rateLimitRejections map[rateLimitKey]*atomic.Uint64
	breakerStates       map[string]*atomic.Int64
	breakerTransitions  map[breakerTransitionKey]*atomic.Uint64
}

// NewMetrics constructs an initialized Prometheus metrics collector.
func NewMetrics(includeTenantLabel bool) *Metrics {
	return &Metrics{
		includeTenantLabel:  includeTenantLabel,
		httpRequests:        make(map[httpRequestKey]*atomic.Uint64),
		httpDurations:       make(map[string]*latencyHistogram),
		rateLimitRejections: make(map[rateLimitKey]*atomic.Uint64),
		breakerStates:       make(map[string]*atomic.Int64),
		breakerTransitions:  make(map[breakerTransitionKey]*atomic.Uint64),
	}
}

func (m *Metrics) formatTenantLabel(tenantID string) string {
	if !m.includeTenantLabel {
		return ""
	}
	if tenantID == "" {
		return "anonymous"
	}
	return tenantID
}

// RecordHTTPRequest increments request counters and observes route latency.
func (m *Metrics) RecordHTTPRequest(method, route string, status int, tenantID string, duration time.Duration) {
	if m == nil {
		return
	}

	reqKey := httpRequestKey{
		method: method,
		route:  route,
		status: status,
		tenant: m.formatTenantLabel(tenantID),
	}

	m.mu.RLock()
	counter := m.httpRequests[reqKey]
	hist := m.httpDurations[route]
	m.mu.RUnlock()

	if counter == nil || hist == nil {
		m.mu.Lock()
		counter = m.httpRequests[reqKey]
		if counter == nil {
			counter = &atomic.Uint64{}
			m.httpRequests[reqKey] = counter
		}
		hist = m.httpDurations[route]
		if hist == nil {
			hist = newLatencyHistogram()
			m.httpDurations[route] = hist
		}
		m.mu.Unlock()
	}

	counter.Add(1)
	hist.observe(duration.Seconds())
}

// RecordRateLimitRejection increments the 429 rejection counter for tier and optional tenant.
func (m *Metrics) RecordRateLimitRejection(tier, tenantID string) {
	if m == nil {
		return
	}

	key := rateLimitKey{
		tier:   tier,
		tenant: m.formatTenantLabel(tenantID),
	}

	m.mu.RLock()
	counter := m.rateLimitRejections[key]
	m.mu.RUnlock()

	if counter == nil {
		m.mu.Lock()
		counter = m.rateLimitRejections[key]
		if counter == nil {
			counter = &atomic.Uint64{}
			m.rateLimitRejections[key] = counter
		}
		m.mu.Unlock()
	}

	counter.Add(1)
}

// SetBreakerState updates the current state gauge (0=closed, 1=open, 2=half-open) for upstream.
func (m *Metrics) SetBreakerState(upstream string, state int) {
	if m == nil {
		return
	}

	m.mu.RLock()
	gauge := m.breakerStates[upstream]
	m.mu.RUnlock()

	if gauge == nil {
		m.mu.Lock()
		gauge = m.breakerStates[upstream]
		if gauge == nil {
			gauge = &atomic.Int64{}
			m.breakerStates[upstream] = gauge
		}
		m.mu.Unlock()
	}

	gauge.Store(int64(state))
}

// RecordBreakerTransition increments the transition counter when an upstream breaker changes state.
func (m *Metrics) RecordBreakerTransition(upstream, from, to string) {
	if m == nil {
		return
	}

	key := breakerTransitionKey{
		upstream: upstream,
		from:     from,
		to:       to,
	}

	m.mu.RLock()
	counter := m.breakerTransitions[key]
	m.mu.RUnlock()

	if counter == nil {
		m.mu.Lock()
		counter = m.breakerTransitions[key]
		if counter == nil {
			counter = &atomic.Uint64{}
			m.breakerTransitions[key] = counter
		}
		m.mu.Unlock()
	}

	counter.Add(1)
}

type httpSample struct {
	key   httpRequestKey
	value uint64
}

type rateLimitSample struct {
	key   rateLimitKey
	value uint64
}

type breakerStateSample struct {
	upstream string
	value    int64
}

type breakerTransitionSample struct {
	key   breakerTransitionKey
	value uint64
}

// WritePrometheus writes all collected metrics in sorted Prometheus 0.0.4 text format.
func (m *Metrics) WritePrometheus(w io.Writer) error {
	if m == nil {
		return errors.New("observability: metrics must not be nil")
	}
	if w == nil {
		return errors.New("observability: writer must not be nil")
	}

	m.mu.RLock()
	httpSamples := make([]httpSample, 0, len(m.httpRequests))
	for k, c := range m.httpRequests {
		httpSamples = append(httpSamples, httpSample{key: k, value: c.Load()})
	}

	histSnapshots := make([]histogramSnapshot, 0, len(m.httpDurations))
	for route, h := range m.httpDurations {
		histSnapshots = append(histSnapshots, h.snapshot(route))
	}

	rlSamples := make([]rateLimitSample, 0, len(m.rateLimitRejections))
	for k, c := range m.rateLimitRejections {
		rlSamples = append(rlSamples, rateLimitSample{key: k, value: c.Load()})
	}

	stateSamples := make([]breakerStateSample, 0, len(m.breakerStates))
	for upstream, g := range m.breakerStates {
		stateSamples = append(stateSamples, breakerStateSample{upstream: upstream, value: g.Load()})
	}

	transSamples := make([]breakerTransitionSample, 0, len(m.breakerTransitions))
	for k, c := range m.breakerTransitions {
		transSamples = append(transSamples, breakerTransitionSample{key: k, value: c.Load()})
	}
	m.mu.RUnlock()

	slices.SortFunc(httpSamples, func(a, b httpSample) int {
		return cmp.Or(
			cmp.Compare(a.key.method, b.key.method),
			cmp.Compare(a.key.route, b.key.route),
			cmp.Compare(a.key.status, b.key.status),
			cmp.Compare(a.key.tenant, b.key.tenant),
		)
	})
	slices.SortFunc(histSnapshots, func(a, b histogramSnapshot) int {
		return cmp.Compare(a.route, b.route)
	})
	slices.SortFunc(rlSamples, func(a, b rateLimitSample) int {
		return cmp.Or(
			cmp.Compare(a.key.tier, b.key.tier),
			cmp.Compare(a.key.tenant, b.key.tenant),
		)
	})
	slices.SortFunc(stateSamples, func(a, b breakerStateSample) int {
		return cmp.Compare(a.upstream, b.upstream)
	})
	slices.SortFunc(transSamples, func(a, b breakerTransitionSample) int {
		return cmp.Or(
			cmp.Compare(a.key.upstream, b.key.upstream),
			cmp.Compare(a.key.from, b.key.from),
			cmp.Compare(a.key.to, b.key.to),
		)
	})

	var buf bytes.Buffer
	buf.WriteString("# HELP lintel_http_requests_total Total number of HTTP requests processed.\n")
	buf.WriteString("# TYPE lintel_http_requests_total counter\n")
	for _, s := range httpSamples {
		if m.includeTenantLabel {
			fmt.Fprintf(
				&buf,
				"lintel_http_requests_total{method=\"%s\",route=\"%s\",status=\"%s\",tenant=\"%s\"} %d\n",
				escapeLabelValue(s.key.method),
				escapeLabelValue(s.key.route),
				strconv.Itoa(s.key.status),
				escapeLabelValue(s.key.tenant),
				s.value,
			)
		} else {
			fmt.Fprintf(
				&buf,
				"lintel_http_requests_total{method=\"%s\",route=\"%s\",status=\"%s\"} %d\n",
				escapeLabelValue(s.key.method),
				escapeLabelValue(s.key.route),
				strconv.Itoa(s.key.status),
				s.value,
			)
		}
	}

	buf.WriteString("# HELP lintel_http_request_duration_seconds HTTP request latency histogram.\n")
	buf.WriteString("# TYPE lintel_http_request_duration_seconds histogram\n")
	for _, h := range histSnapshots {
		escapedRoute := escapeLabelValue(h.route)
		for i, bound := range defaultLatencyBuckets {
			fmt.Fprintf(
				&buf,
				"lintel_http_request_duration_seconds_bucket{route=\"%s\",le=\"%s\"} %d\n",
				escapedRoute,
				strconv.FormatFloat(bound, 'g', -1, 64),
				h.buckets[i],
			)
		}
		fmt.Fprintf(
			&buf,
			"lintel_http_request_duration_seconds_bucket{route=\"%s\",le=\"+Inf\"} %d\n",
			escapedRoute,
			h.count,
		)
		fmt.Fprintf(
			&buf,
			"lintel_http_request_duration_seconds_sum{route=\"%s\"} %s\n",
			escapedRoute,
			strconv.FormatFloat(h.sumSec, 'g', -1, 64),
		)
		fmt.Fprintf(
			&buf,
			"lintel_http_request_duration_seconds_count{route=\"%s\"} %d\n",
			escapedRoute,
			h.count,
		)
	}

	buf.WriteString("# HELP lintel_rate_limit_rejected_total Total number of requests rejected with 429.\n")
	buf.WriteString("# TYPE lintel_rate_limit_rejected_total counter\n")
	for _, s := range rlSamples {
		if m.includeTenantLabel {
			fmt.Fprintf(
				&buf,
				"lintel_rate_limit_rejected_total{tier=\"%s\",tenant=\"%s\"} %d\n",
				escapeLabelValue(s.key.tier),
				escapeLabelValue(s.key.tenant),
				s.value,
			)
		} else {
			fmt.Fprintf(
				&buf,
				"lintel_rate_limit_rejected_total{tier=\"%s\"} %d\n",
				escapeLabelValue(s.key.tier),
				s.value,
			)
		}
	}

	buf.WriteString("# HELP lintel_circuit_breaker_state Current upstream circuit breaker state (0=closed, 1=open, 2=half-open).\n")
	buf.WriteString("# TYPE lintel_circuit_breaker_state gauge\n")
	for _, s := range stateSamples {
		fmt.Fprintf(
			&buf,
			"lintel_circuit_breaker_state{upstream=\"%s\"} %d\n",
			escapeLabelValue(s.upstream),
			s.value,
		)
	}

	buf.WriteString("# HELP lintel_circuit_breaker_transitions_total Total number of upstream circuit breaker state transitions.\n")
	buf.WriteString("# TYPE lintel_circuit_breaker_transitions_total counter\n")
	for _, s := range transSamples {
		fmt.Fprintf(
			&buf,
			"lintel_circuit_breaker_transitions_total{upstream=\"%s\",from=\"%s\",to=\"%s\"} %d\n",
			escapeLabelValue(s.key.upstream),
			escapeLabelValue(s.key.from),
			escapeLabelValue(s.key.to),
			s.value,
		)
	}

	_, err := w.Write(buf.Bytes())
	return err
}

func escapeLabelValue(v string) string {
	var b strings.Builder
	b.Grow(len(v))
	for i := range len(v) {
		switch v[i] {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(v[i])
		}
	}
	return b.String()
}

// MetricsHandler returns a Gin handler exposing m in Prometheus text exposition format.
func MetricsHandler(m *Metrics) gin.HandlerFunc {
	return func(c *gin.Context) {
		var buf bytes.Buffer
		if err := m.WritePrometheus(&buf); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "metrics unavailable"})
			return
		}
		c.Data(http.StatusOK, PrometheusContentType, buf.Bytes())
	}
}
