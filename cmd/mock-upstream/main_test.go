package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestUsersHandler(t *testing.T) {
	chaos := &chaosState{}
	h := newUsersHandler(chaos)

	req := httptest.NewRequest(http.MethodGet, "/users/42", nil)
	req.Header.Set("X-Tenant-Id", "tenant-alpha")
	req.Header.Set("X-Request-Id", "req-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if body["id"] != "42" || body["tenant"] != "tenant-alpha" || body["request_id"] != "req-1" {
		t.Fatalf("unexpected users payload: %+v", body)
	}
}

func TestOrdersHandler_NormalAndChaosToggle(t *testing.T) {
	chaos := &chaosState{}
	h := newOrdersHandler(chaos, nil)

	// 1. Healthy list response.
	listReq := httptest.NewRequest(http.MethodGet, "/orders?user_id=42", nil)
	listRec := httptest.NewRecorder()
	h.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /orders, got %d", listRec.Code)
	}
	var items []map[string]any
	if err := json.Unmarshal(listRec.Body.Bytes(), &items); err != nil || len(items) != 1 || items[0]["user_id"] != "42" {
		t.Fatalf("unexpected orders list payload: %s (%v)", listRec.Body.String(), err)
	}

	// 2. Healthy single order response.
	itemReq := httptest.NewRequest(http.MethodGet, "/orders/7", nil)
	itemRec := httptest.NewRecorder()
	h.ServeHTTP(itemRec, itemReq)
	if itemRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /orders/7, got %d", itemRec.Code)
	}

	// 3. Toggle orders down -> both endpoints return 500.
	toggleReq := httptest.NewRequest(http.MethodPost, "/chaos/toggle-orders-down", nil)
	toggleRec := httptest.NewRecorder()
	h.ServeHTTP(toggleRec, toggleReq)
	if toggleRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on chaos toggle, got %d", toggleRec.Code)
	}
	var toggleBody map[string]bool
	if err := json.Unmarshal(toggleRec.Body.Bytes(), &toggleBody); err != nil || !toggleBody["orders_down"] {
		t.Fatalf("expected orders_down true, got %s (%v)", toggleRec.Body.String(), err)
	}

	downReq := httptest.NewRequest(http.MethodGet, "/orders/7", nil)
	downRec := httptest.NewRecorder()
	h.ServeHTTP(downRec, downReq)
	if downRec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 when orders_down=true, got %d", downRec.Code)
	}

	downListReq := httptest.NewRequest(http.MethodGet, "/orders?user_id=42", nil)
	downListRec := httptest.NewRecorder()
	h.ServeHTTP(downListRec, downListReq)
	if downListRec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on list when orders_down=true, got %d", downListRec.Code)
	}

	// 4. Toggle orders back up -> returns 200.
	toggleBackReq := httptest.NewRequest(http.MethodPost, "/chaos/toggle-orders-down", nil)
	toggleBackRec := httptest.NewRecorder()
	h.ServeHTTP(toggleBackRec, toggleBackReq)
	if toggleBackRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on second toggle, got %d", toggleBackRec.Code)
	}

	upReq := httptest.NewRequest(http.MethodGet, "/orders/7", nil)
	upRec := httptest.NewRecorder()
	h.ServeHTTP(upRec, upReq)
	if upRec.Code != http.StatusOK {
		t.Fatalf("expected 200 after toggling back up, got %d", upRec.Code)
	}
}

func TestChaosDelayAndCancellation(t *testing.T) {
	chaos := &chaosState{}
	h := newOrdersHandler(chaos, nil)

	// Valid chaos delay update.
	setReq := httptest.NewRequest(http.MethodPost, "/chaos/delay?ms=150", nil)
	setRec := httptest.NewRecorder()
	h.ServeHTTP(setRec, setReq)
	if setRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /chaos/delay, got %d", setRec.Code)
	}

	statusReq := httptest.NewRequest(http.MethodGet, "/chaos/status", nil)
	statusRec := httptest.NewRecorder()
	h.ServeHTTP(statusRec, statusReq)
	if statusRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /chaos/status, got %d", statusRec.Code)
	}
	var statusBody map[string]any
	if err := json.Unmarshal(statusRec.Body.Bytes(), &statusBody); err != nil {
		t.Fatalf("invalid status JSON: %v", err)
	}
	if statusBody["delay_ms"] != float64(150) {
		t.Fatalf("expected delay_ms 150, got %v", statusBody["delay_ms"])
	}

	// Invalid delay parameter returns 400.
	badReq := httptest.NewRequest(http.MethodPost, "/chaos/delay?ms=-5", nil)
	badRec := httptest.NewRecorder()
	h.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for negative delay, got %d", badRec.Code)
	}

	// Request with ?delay=500ms cancels promptly on a 25ms context deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	start := time.Now()
	canceledReq := httptest.NewRequest(http.MethodGet, "/orders/1?delay=500ms", nil).WithContext(ctx)
	canceledRec := httptest.NewRecorder()
	h.ServeHTTP(canceledRec, canceledReq)
	if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
		t.Fatalf("expected handler to abort promptly on context deadline, took %v", elapsed)
	}
}

