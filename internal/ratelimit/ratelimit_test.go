package ratelimit

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"lintel/internal/config"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func defaultTestTiers() map[string]config.TierConfig {
	return map[string]config.TierConfig{
		"free": {RatePerSec: 2, Burst: 5},
		"pro":  {RatePerSec: 20, Burst: 50},
	}
}

func TestNewMemoryStore_Errors(t *testing.T) {
	tests := []struct {
		name     string
		tiers    map[string]config.TierConfig
		interval time.Duration
		ttl      time.Duration
	}{
		{
			name:     "empty tiers",
			tiers:    nil,
			interval: time.Minute,
			ttl:      5 * time.Minute,
		},
		{
			name: "blank tier name",
			tiers: map[string]config.TierConfig{
				"  ": {RatePerSec: 2, Burst: 5},
			},
			interval: time.Minute,
			ttl:      5 * time.Minute,
		},
		{
			name: "non-positive rate",
			tiers: map[string]config.TierConfig{
				"free": {RatePerSec: 0, Burst: 5},
			},
			interval: time.Minute,
			ttl:      5 * time.Minute,
		},
		{
			name: "nan rate",
			tiers: map[string]config.TierConfig{
				"free": {RatePerSec: math.NaN(), Burst: 5},
			},
			interval: time.Minute,
			ttl:      5 * time.Minute,
		},
		{
			name: "non-positive burst",
			tiers: map[string]config.TierConfig{
				"free": {RatePerSec: 2, Burst: 0},
			},
			interval: time.Minute,
			ttl:      5 * time.Minute,
		},
		{
			name:     "non-positive eviction interval",
			tiers:    defaultTestTiers(),
			interval: 0,
			ttl:      5 * time.Minute,
		},
		{
			name:     "non-positive idle ttl",
			tiers:    defaultTestTiers(),
			interval: time.Minute,
			ttl:      0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewMemoryStore(tc.tiers, tc.interval, tc.ttl); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestMemoryStore_BurstAndExactRemaining(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	store, err := newMemoryStoreWithClock(defaultTestTiers(), time.Minute, 5*time.Minute, clk.Now)
	if err != nil {
		t.Fatalf("newMemoryStoreWithClock: %v", err)
	}

	ctx := context.Background()
	for expectedRemaining := 4; expectedRemaining >= 0; expectedRemaining-- {
		dec, err := store.Allow(ctx, "tenant-alpha", "free")
		if err != nil {
			t.Fatalf("Allow unexpected error: %v", err)
		}
		if !dec.Allowed {
			t.Fatalf("expected request with remaining %d to be allowed", expectedRemaining)
		}
		if dec.Limit != 5 {
			t.Fatalf("expected Limit 5, got %d", dec.Limit)
		}
		if dec.Remaining != expectedRemaining {
			t.Fatalf("expected Remaining %d, got %d", expectedRemaining, dec.Remaining)
		}
	}

	// 6th request exceeds burst of 5; at 2 req/s, next token arrives in 500ms.
	denied, err := store.Allow(ctx, "tenant-alpha", "free")
	if err != nil {
		t.Fatalf("Allow unexpected error on 6th call: %v", err)
	}
	if denied.Allowed {
		t.Fatal("expected 6th request to be denied")
	}
	if denied.Limit != 5 || denied.Remaining != 0 {
		t.Fatalf("unexpected denied metadata: %+v", denied)
	}
	if denied.RetryAfter != 500*time.Millisecond {
		t.Fatalf("expected RetryAfter 500ms, got %v", denied.RetryAfter)
	}
}

func TestMemoryStore_DeniedCallsDoNotDrainTokens(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	store, err := newMemoryStoreWithClock(defaultTestTiers(), time.Minute, 5*time.Minute, clk.Now)
	if err != nil {
		t.Fatalf("newMemoryStoreWithClock: %v", err)
	}

	ctx := context.Background()
	for range 5 {
		dec, err := store.Allow(ctx, "tenant-alpha", "free")
		if err != nil || !dec.Allowed {
			t.Fatalf("expected burst request allowed, got %+v, %v", dec, err)
		}
	}

	// Hammer with 10 denied requests; CancelAt must prevent future token consumption.
	for i := range 10 {
		dec, err := store.Allow(ctx, "tenant-alpha", "free")
		if err != nil {
			t.Fatalf("Allow error on denied call %d: %v", i, err)
		}
		if dec.Allowed {
			t.Fatalf("expected call %d to be denied", i)
		}
	}

	// Advance 500ms (1 token at 2 req/s): the very next call must succeed.
	clk.Advance(500 * time.Millisecond)
	dec, err := store.Allow(ctx, "tenant-alpha", "free")
	if err != nil {
		t.Fatalf("Allow after 500ms error: %v", err)
	}
	if !dec.Allowed {
		t.Fatalf("expected request after 500ms refill to succeed (denied calls leaked tokens): %+v", dec)
	}
}

func TestMemoryStore_RefillOverTime(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	store, err := newMemoryStoreWithClock(defaultTestTiers(), time.Minute, 5*time.Minute, clk.Now)
	if err != nil {
		t.Fatalf("newMemoryStoreWithClock: %v", err)
	}

	ctx := context.Background()
	for range 5 {
		_, _ = store.Allow(ctx, "tenant-alpha", "free")
	}

	// Advance 1s at 2 req/s -> 2 tokens refilled, 3rd denied.
	clk.Advance(1 * time.Second)
	for i := range 2 {
		dec, err := store.Allow(ctx, "tenant-alpha", "free")
		if err != nil || !dec.Allowed {
			t.Fatalf("expected refilled request %d allowed, got %+v, %v", i, dec, err)
		}
	}

	dec, err := store.Allow(ctx, "tenant-alpha", "free")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if dec.Allowed {
		t.Fatal("expected 3rd request after 1s refill to be denied")
	}
}

func TestMemoryStore_TenantIsolation(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	store, err := newMemoryStoreWithClock(defaultTestTiers(), time.Minute, 5*time.Minute, clk.Now)
	if err != nil {
		t.Fatalf("newMemoryStoreWithClock: %v", err)
	}

	ctx := context.Background()
	for range 5 {
		_, _ = store.Allow(ctx, "tenant-alpha", "free")
	}
	freeDenied, _ := store.Allow(ctx, "tenant-alpha", "free")
	if freeDenied.Allowed {
		t.Fatal("expected free tenant to be throttled")
	}

	proAllowed, err := store.Allow(ctx, "tenant-beta", "pro")
	if err != nil || !proAllowed.Allowed || proAllowed.Limit != 50 {
		t.Fatalf("expected pro tenant unaffected, got %+v, %v", proAllowed, err)
	}
}

func TestMemoryStore_Errors(t *testing.T) {
	store, err := NewMemoryStore(defaultTestTiers(), time.Minute, 5*time.Minute)
	if err != nil {
		t.Fatalf("NewMemoryStore: %v", err)
	}

	if _, err := store.Allow(context.Background(), " ", "free"); err == nil {
		t.Fatal("expected error for blank tenantID")
	}
	if _, err := store.Allow(context.Background(), "tenant-alpha", "enterprise"); err == nil {
		t.Fatal("expected error for unknown tier")
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.Allow(canceledCtx, "tenant-alpha", "free"); err == nil {
		t.Fatal("expected error for canceled context")
	}

	var nilStore *MemoryStore
	if _, err := nilStore.Allow(context.Background(), "tenant-alpha", "free"); err == nil {
		t.Fatal("expected error for nil store")
	}
}

func TestMemoryStore_EvictIdle(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	store, err := newMemoryStoreWithClock(defaultTestTiers(), time.Minute, 5*time.Minute, clk.Now)
	if err != nil {
		t.Fatalf("newMemoryStoreWithClock: %v", err)
	}

	ctx := context.Background()
	_, _ = store.Allow(ctx, "stale-tenant", "free")
	_, _ = store.Allow(ctx, "active-tenant", "pro")

	clk.Advance(3 * time.Minute)
	_, _ = store.Allow(ctx, "active-tenant", "pro")

	// At +6m, stale-tenant is idle for 6m (>5m), active-tenant is idle for 3m (<=5m).
	clk.Advance(3 * time.Minute)
	evicted := store.EvictIdle(clk.Now())
	if evicted != 1 {
		t.Fatalf("expected 1 evicted tenant, got %d", evicted)
	}
	if store.Len() != 1 {
		t.Fatalf("expected 1 remaining tenant, got %d", store.Len())
	}
}

func TestMemoryStore_StartEvictionLifecycle(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	store, err := newMemoryStoreWithClock(defaultTestTiers(), 10*time.Millisecond, 50*time.Millisecond, clk.Now)
	if err != nil {
		t.Fatalf("newMemoryStoreWithClock: %v", err)
	}

	_, _ = store.Allow(context.Background(), "tenant-alpha", "free")
	if store.Len() != 1 {
		t.Fatalf("expected Len 1, got %d", store.Len())
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := store.StartEviction(ctx)

	clk.Advance(100 * time.Millisecond)

	deadline := time.Now().Add(time.Second)
	for store.Len() != 0 {
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatal("timed out waiting for background eviction")
		}
		time.Sleep(5 * time.Millisecond)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for eviction goroutine shutdown")
	}
}

func TestMemoryStore_ConcurrentAccess(t *testing.T) {
	store, err := NewMemoryStore(defaultTestTiers(), time.Minute, 5*time.Minute)
	if err != nil {
		t.Fatalf("NewMemoryStore: %v", err)
	}

	ctx := context.Background()
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			tenantID := fmt.Sprintf("tenant-%d", worker%4)
			for j := range 250 {
				if _, err := store.Allow(ctx, tenantID, "pro"); err != nil {
					t.Errorf("Allow unexpected error: %v", err)
				}
				if j%50 == 0 {
					store.EvictIdle(time.Now())
				}
			}
		}(i)
	}
	wg.Wait()
}

func BenchmarkRateLimiter_SingleTenant(b *testing.B) {
	store, err := NewMemoryStore(map[string]config.TierConfig{
		"bench": {RatePerSec: 1_000_000, Burst: 1_000_000},
	}, time.Minute, 5*time.Minute)
	if err != nil {
		b.Fatalf("NewMemoryStore: %v", err)
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := store.Allow(ctx, "tenant-bench", "bench"); err != nil {
			b.Fatalf("Allow: %v", err)
		}
	}
}

func BenchmarkRateLimiter_ParallelMultiTenant(b *testing.B) {
	store, err := NewMemoryStore(map[string]config.TierConfig{
		"bench": {RatePerSec: 1_000_000, Burst: 1_000_000},
	}, time.Minute, 5*time.Minute)
	if err != nil {
		b.Fatalf("NewMemoryStore: %v", err)
	}

	tenants := make([]string, 32)
	for i := range tenants {
		tenants[i] = fmt.Sprintf("tenant-%d", i)
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, err := store.Allow(ctx, tenants[i%len(tenants)], "bench"); err != nil {
				b.Fatalf("Allow: %v", err)
			}
			i++
		}
	})
}

