package aggregator

import (
	"bytes"
	"encoding/json"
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
	"lintel/internal/proxy"
)

func init() {
	gin.SetMode(gin.TestMode)
}

func newTestRouter(usersURL, ordersURL string, timeout time.Duration, maxBytes int64, usersRT, ordersRT http.RoundTripper) (*gin.Engine, error) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	if usersRT == nil {
		usersRT = proxy.NewTransport(timeout)
	}
	if ordersRT == nil {
		ordersRT = proxy.NewTransport(timeout)
	}

	usersEP := UpstreamEndpoint{
		Name:    "users",
		BaseURL: &url.URL{},
		Client:  &http.Client{Transport: usersRT},
	}
	parsedUsers, err := url.Parse(usersURL)
	if err != nil {
		return nil, err
	}
	usersEP.BaseURL = parsedUsers

	parsedOrders, err := url.Parse(ordersURL)
	if err != nil {
		return nil, err
	}
	ordersEP := UpstreamEndpoint{
		Name:    "orders",
		BaseURL: parsedOrders,
		Client:  &http.Client{Transport: ordersRT},
	}

	handler, err := NewDashboardHandler(usersEP, ordersEP, timeout, maxBytes, StrictPolicy{}, logger)
	if err != nil {
		return nil, err
	}

	r := gin.New()
	r.Use(middleware.RequestID())
	r.Use(func(c *gin.Context) {
		ctx := middleware.WithTenantID(c.Request.Context(), "tenant-pro")
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	})
	r.GET("/api/v1/dashboard/:userId", handler)
	return r, nil
}

func TestDashboard_ConcurrentSuccessAndHeaders(t *testing.T) {
	// Barrier proves both upstream requests are in flight at the same time.
	usersArrived := make(chan struct{})
	ordersArrived := make(chan struct{})

	var usersPath, usersReqID, usersTenant string
	users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		usersPath = r.URL.Path
		usersReqID = r.Header.Get(middleware.HeaderRequestID)
		usersTenant = r.Header.Get(proxy.HeaderTenantID)
		close(usersArrived)
		select {
		case <-ordersArrived:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"42","name":"Ada"}`))
	}))
	defer users.Close()

	var ordersPath, ordersQuery, ordersReqID, ordersTenant string
	orders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ordersPath = r.URL.Path
		ordersQuery = r.URL.RawQuery
		ordersReqID = r.Header.Get(middleware.HeaderRequestID)
		ordersTenant = r.Header.Get(proxy.HeaderTenantID)
		close(ordersArrived)
		select {
		case <-usersArrived:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"id":"ord-1","total":99}]`))
	}))
	defer orders.Close()

	r, err := newTestRouter(users.URL, orders.URL, 2*time.Second, DefaultMaxResponseBytes, nil, nil)
	if err != nil {
		t.Fatalf("newTestRouter: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/42", nil)
	req.Header.Set(middleware.HeaderRequestID, "req-dash-42")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	if usersPath != "/users/42" {
		t.Fatalf("expected users path '/users/42', got %q", usersPath)
	}
	if ordersPath != "/orders" || ordersQuery != "user_id=42" {
		t.Fatalf("expected '/orders?user_id=42', got %q?%q", ordersPath, ordersQuery)
	}
	if usersReqID != "req-dash-42" || ordersReqID != "req-dash-42" {
		t.Fatalf("expected propagated X-Request-Id 'req-dash-42', got users=%q orders=%q", usersReqID, ordersReqID)
	}
	if usersTenant != "tenant-pro" || ordersTenant != "tenant-pro" {
		t.Fatalf("expected propagated X-Tenant-Id 'tenant-pro', got users=%q orders=%q", usersTenant, ordersTenant)
	}

	var payload struct {
		User   map[string]string   `json:"user"`
		Orders []map[string]any    `json:"orders"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("invalid merged JSON response: %v (%s)", err, rec.Body.String())
	}
	if payload.User["name"] != "Ada" || len(payload.Orders) != 1 || payload.Orders[0]["id"] != "ord-1" {
		t.Fatalf("unexpected merged payload: %+v", payload)
	}
}

func TestDashboard_SiblingCanceledOnFailure(t *testing.T) {
	siblingCanceled := make(chan struct{})
	usersStarted := make(chan struct{})

	users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(usersStarted)
		<-r.Context().Done()
		close(siblingCanceled)
	}))
	defer users.Close()

	orders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-usersStarted
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer orders.Close()

	r, err := newTestRouter(users.URL, orders.URL, 5*time.Second, DefaultMaxResponseBytes, nil, nil)
	if err != nil {
		t.Fatalf("newTestRouter: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/42", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 Bad Gateway, got %d (%s)", rec.Code, rec.Body.String())
	}

	select {
	case <-siblingCanceled:
	case <-time.After(time.Second):
		t.Fatal("expected sibling users request context to cancel immediately on orders 500")
	}
}

func TestDashboard_AggregateTimeoutReturns504(t *testing.T) {
	usersCanceled := make(chan struct{})
	users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		close(usersCanceled)
	}))
	defer users.Close()

	orders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer orders.Close()

	r, err := newTestRouter(users.URL, orders.URL, 40*time.Millisecond, DefaultMaxResponseBytes, nil, nil)
	if err != nil {
		t.Fatalf("newTestRouter: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/42", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("expected 504 Gateway Timeout, got %d (%s)", rec.Code, rec.Body.String())
	}

	select {
	case <-usersCanceled:
	case <-time.After(time.Second):
		t.Fatal("expected sibling request to cancel on timeout")
	}
}

func TestDashboard_OpenBreakerShortCircuits503(t *testing.T) {
	users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"id":"42"}`))
	}))
	defer users.Close()

	var ordersHits atomic.Int64
	orders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ordersHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer orders.Close()

	cb, err := circuitbreaker.New("orders", circuitbreaker.Config{
		FailureThreshold:  1,
		Cooldown:          time.Minute,
		HalfOpenMaxProbes: 1,
	}, nil)
	if err != nil {
		t.Fatalf("circuitbreaker.New: %v", err)
	}
	done, _ := cb.Allow()
	done(false) // Trip orders breaker Open.

	ordersRT, err := proxy.NewBreakerTransport(proxy.NewTransport(time.Second), cb)
	if err != nil {
		t.Fatalf("NewBreakerTransport: %v", err)
	}

	r, err := newTestRouter(users.URL, orders.URL, time.Second, DefaultMaxResponseBytes, nil, ordersRT)
	if err != nil {
		t.Fatalf("newTestRouter: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/42", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable, got %d (%s)", rec.Code, rec.Body.String())
	}
	if ordersHits.Load() != 0 {
		t.Fatalf("expected 0 hits to open-circuit orders upstream, got %d", ordersHits.Load())
	}
}

func TestDashboard_ResponseCapAndInvalidJSON(t *testing.T) {
	t.Run("oversized upstream response returns 502", func(t *testing.T) {
		users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"id":"42","pad":"` + strings.Repeat("a", 64) + `"}`))
		}))
		defer users.Close()
		orders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`[]`))
		}))
		defer orders.Close()

		r, err := newTestRouter(users.URL, orders.URL, time.Second, 32, nil, nil)
		if err != nil {
			t.Fatalf("newTestRouter: %v", err)
		}

		req := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/42", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadGateway {
			t.Fatalf("expected 502 for oversized upstream body, got %d", rec.Code)
		}
	})

	t.Run("invalid json returns 502", func(t *testing.T) {
		users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`not-json`))
		}))
		defer users.Close()
		orders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`[]`))
		}))
		defer orders.Close()

		r, err := newTestRouter(users.URL, orders.URL, time.Second, DefaultMaxResponseBytes, nil, nil)
		if err != nil {
			t.Fatalf("newTestRouter: %v", err)
		}

		req := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/42", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadGateway {
			t.Fatalf("expected 502 for invalid JSON, got %d", rec.Code)
		}
	})
}

func TestDashboard_Upstream404AndBadUserID(t *testing.T) {
	users := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer users.Close()
	orders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[]`))
	}))
	defer orders.Close()

	r, err := newTestRouter(users.URL, orders.URL, time.Second, DefaultMaxResponseBytes, nil, nil)
	if err != nil {
		t.Fatalf("newTestRouter: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/999", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when upstream returns 404, got %d", rec.Code)
	}

	badReq := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/%20", nil)
	badRec := httptest.NewRecorder()
	r.ServeHTTP(badRec, badReq)

	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for blank userId, got %d", badRec.Code)
	}
}
