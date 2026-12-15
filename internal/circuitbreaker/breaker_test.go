package circuitbreaker

import (
	"errors"
	"sync"
	"testing"
	"time"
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

func defaultTestConfig() Config {
	return Config{
		FailureThreshold:  3,
		Cooldown:          15 * time.Second,
		HalfOpenMaxProbes: 2,
	}
}

func TestNew_Errors(t *testing.T) {
	tests := []struct {
		name        string
		breakerName string
		cfg         Config
	}{
		{name: "blank name", breakerName: "  ", cfg: defaultTestConfig()},
		{name: "zero failure threshold", breakerName: "users", cfg: Config{FailureThreshold: 0, Cooldown: time.Second, HalfOpenMaxProbes: 1}},
		{name: "zero cooldown", breakerName: "users", cfg: Config{FailureThreshold: 3, Cooldown: 0, HalfOpenMaxProbes: 1}},
		{name: "zero half open probes", breakerName: "users", cfg: Config{FailureThreshold: 3, Cooldown: time.Second, HalfOpenMaxProbes: 0}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.breakerName, tc.cfg, nil); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestStateMachine_ClosedSuccessResetsFailures(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	cb, err := newWithClock("users", defaultTestConfig(), nil, clk.Now)
	if err != nil {
		t.Fatalf("newWithClock: %v", err)
	}

	// Two failures followed by one success must reset the consecutive failure counter.
	for range 2 {
		done, err := cb.Allow()
		if err != nil {
			t.Fatalf("Allow: %v", err)
		}
		done(false)
	}
	done, err := cb.Allow()
	if err != nil {
		t.Fatalf("Allow: %v", err)
	}
	done(true)

	if cb.State() != StateClosed {
		t.Fatalf("expected StateClosed after reset, got %s", cb.State())
	}

	// Two more failures still must not trip (counter restarted at 0).
	for range 2 {
		done, err := cb.Allow()
		if err != nil {
			t.Fatalf("Allow: %v", err)
		}
		done(false)
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected StateClosed before 3 consecutive failures, got %s", cb.State())
	}

	// 3rd consecutive failure trips to Open.
	done, err = cb.Allow()
	if err != nil {
		t.Fatalf("Allow: %v", err)
	}
	done(false)
	if cb.State() != StateOpen {
		t.Fatalf("expected StateOpen after 3 consecutive failures, got %s", cb.State())
	}
}

func TestStateMachine_FullCycleAndProbeFailure(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	cb, err := newWithClock("orders", defaultTestConfig(), nil, clk.Now)
	if err != nil {
		t.Fatalf("newWithClock: %v", err)
	}

	// Trip Closed -> Open.
	for range 3 {
		done, err := cb.Allow()
		if err != nil {
			t.Fatalf("Allow: %v", err)
		}
		done(false)
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected StateOpen, got %s", cb.State())
	}

	// Reject while within cooldown.
	clk.Advance(14 * time.Second)
	if _, err := cb.Allow(); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen during cooldown, got %v", err)
	}

	// Advance past cooldown -> HalfOpen; a failing probe trips back to Open.
	clk.Advance(1 * time.Second)
	if cb.State() != StateHalfOpen {
		t.Fatalf("expected StateHalfOpen after cooldown, got %s", cb.State())
	}
	probe1, err := cb.Allow()
	if err != nil {
		t.Fatalf("Allow probe1: %v", err)
	}
	probe1(false)
	if cb.State() != StateOpen {
		t.Fatalf("expected StateOpen immediately after probe failure, got %s", cb.State())
	}

	// Second cooldown expires -> 2 successful probes reset to Closed.
	clk.Advance(15 * time.Second)
	for i := range 2 {
		p, err := cb.Allow()
		if err != nil {
			t.Fatalf("Allow recovery probe %d: %v", i+1, err)
		}
		p(true)
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected StateClosed after 2 probe successes, got %s", cb.State())
	}
}

func TestStateMachine_HalfOpenProbeCap(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	cb, err := newWithClock("orders", defaultTestConfig(), nil, clk.Now)
	if err != nil {
		t.Fatalf("newWithClock: %v", err)
	}

	for range 3 {
		done, _ := cb.Allow()
		done(false)
	}
	clk.Advance(15 * time.Second)

	// Admit HalfOpenMaxProbes (2) concurrent probes.
	p1, err := cb.Allow()
	if err != nil {
		t.Fatalf("Allow p1: %v", err)
	}
	p2, err := cb.Allow()
	if err != nil {
		t.Fatalf("Allow p2: %v", err)
	}

	// 3rd concurrent caller must be rejected immediately.
	if _, err := cb.Allow(); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen for 3rd concurrent probe, got %v", err)
	}

	// Even after p1 succeeds, p2 is still in flight so a 3rd caller stays capped.
	p1(true)
	if _, err := cb.Allow(); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen while probe 2 is in flight, got %v", err)
	}

	// Completing p2 closes the circuit and opens traffic for normal requests.
	p2(true)
	if cb.State() != StateClosed {
		t.Fatalf("expected StateClosed, got %s", cb.State())
	}
	normal, err := cb.Allow()
	if err != nil {
		t.Fatalf("expected normal request allowed after close: %v", err)
	}
	normal(true)
}

func TestStateMachine_StaleGenerationAndDoubleDone(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	cb, err := newWithClock("users", Config{
		FailureThreshold:  2,
		Cooldown:          10 * time.Second,
		HalfOpenMaxProbes: 1,
	}, nil, clk.Now)
	if err != nil {
		t.Fatalf("newWithClock: %v", err)
	}

	// In-flight request started before the circuit tripped.
	staleDone, err := cb.Allow()
	if err != nil {
		t.Fatalf("Allow stale: %v", err)
	}

	// Trip the circuit with 2 failures.
	for range 2 {
		d, err := cb.Allow()
		if err != nil {
			t.Fatalf("Allow trip: %v", err)
		}
		d(false)
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected StateOpen, got %s", cb.State())
	}

	// Stale completion (and double-call) must not corrupt Open state.
	staleDone(true)
	staleDone(false)
	if cb.State() != StateOpen {
		t.Fatalf("expected StateOpen unchanged after stale completion, got %s", cb.State())
	}

	// Also verify double-done in Closed does not double-count failures.
	clk.Advance(10 * time.Second)
	probe, err := cb.Allow()
	if err != nil {
		t.Fatalf("Allow probe: %v", err)
	}
	probe(true)
	if cb.State() != StateClosed {
		t.Fatalf("expected StateClosed, got %s", cb.State())
	}

	singleFail, err := cb.Allow()
	if err != nil {
		t.Fatalf("Allow singleFail: %v", err)
	}
	singleFail(false)
	singleFail(false) // second call must be ignored by sync.Once
	if cb.State() != StateClosed {
		t.Fatalf("expected StateClosed after single failure called twice, got %s", cb.State())
	}
}

func TestStateMachine_OnChangeOrder(t *testing.T) {
	type transition struct {
		name string
		from State
		to   State
	}

	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	var transitions []transition
	var cb *StateMachine

	cb, err := newWithClock("orders", Config{
		FailureThreshold:  2,
		Cooldown:          5 * time.Second,
		HalfOpenMaxProbes: 1,
	}, func(name string, from, to State) {
		// Calling cb.State() inside onChange proves lock is not held during callback.
		_ = cb.State()
		transitions = append(transitions, transition{name: name, from: from, to: to})
	}, clk.Now)
	if err != nil {
		t.Fatalf("newWithClock: %v", err)
	}

	for range 2 {
		d, _ := cb.Allow()
		d(false)
	}
	clk.Advance(5 * time.Second)
	p, _ := cb.Allow()
	p(true)

	want := []transition{
		{name: "orders", from: StateClosed, to: StateOpen},
		{name: "orders", from: StateOpen, to: StateHalfOpen},
		{name: "orders", from: StateHalfOpen, to: StateClosed},
	}
	if len(transitions) != len(want) {
		t.Fatalf("expected %d transitions, got %d: %+v", len(want), len(transitions), transitions)
	}
	for i := range want {
		if transitions[i] != want[i] {
			t.Fatalf("transition[%d] = %+v, want %+v", i, transitions[i], want[i])
		}
	}
}

func TestStateMachine_ConcurrentAccess(t *testing.T) {
	cb, err := New("users", Config{
		FailureThreshold:  4,
		Cooldown:          5 * time.Millisecond,
		HalfOpenMaxProbes: 2,
	}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := range 200 {
				done, err := cb.Allow()
				if err == nil {
					done((worker+j)%5 != 0)
				}
				if j%25 == 0 {
					_ = cb.State()
				}
			}
		}(i)
	}
	wg.Wait()
}

func BenchmarkCircuitBreaker_Closed(b *testing.B) {
	cb, err := New("bench", defaultTestConfig(), nil)
	if err != nil {
		b.Fatalf("New: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		done, err := cb.Allow()
		if err != nil {
			b.Fatalf("Allow: %v", err)
		}
		done(true)
	}
}

func BenchmarkCircuitBreaker_ParallelClosed(b *testing.B) {
	cb, err := New("bench", defaultTestConfig(), nil)
	if err != nil {
		b.Fatalf("New: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			done, err := cb.Allow()
			if err != nil {
				b.Fatalf("Allow: %v", err)
			}
			done(true)
		}
	})
}

