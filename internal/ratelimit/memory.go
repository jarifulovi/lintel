package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"lintel/internal/config"
)

type clientLimiter struct {
	mu       sync.Mutex
	lim      *rate.Limiter
	tier     string
	lastSeen atomic.Int64
}

// MemoryStore enforces per-tenant token-bucket rate limits in memory with idle TTL eviction.
type MemoryStore struct {
	mu               sync.RWMutex
	limiters         map[string]*clientLimiter
	tiers            map[string]config.TierConfig
	evictionInterval time.Duration
	idleTTL          time.Duration
	now              func() time.Time
}

// NewMemoryStore constructs an in-memory tiered rate limiter with the provided eviction bounds.
func NewMemoryStore(
	tiers map[string]config.TierConfig,
	evictionInterval time.Duration,
	idleTTL time.Duration,
) (*MemoryStore, error) {
	return newMemoryStoreWithClock(tiers, evictionInterval, idleTTL, time.Now)
}

func newMemoryStoreWithClock(
	tiers map[string]config.TierConfig,
	evictionInterval time.Duration,
	idleTTL time.Duration,
	clock func() time.Time,
) (*MemoryStore, error) {
	if len(tiers) == 0 {
		return nil, errors.New("ratelimit: at least one tier is required")
	}
	if evictionInterval <= 0 {
		return nil, errors.New("ratelimit: eviction_interval must be positive")
	}
	if idleTTL <= 0 {
		return nil, errors.New("ratelimit: idle_ttl must be positive")
	}
	if clock == nil {
		return nil, errors.New("ratelimit: clock must not be nil")
	}

	copiedTiers := make(map[string]config.TierConfig, len(tiers))
	for name, cfg := range tiers {
		if strings.TrimSpace(name) == "" {
			return nil, errors.New("ratelimit: tier name must not be empty")
		}
		if math.IsNaN(cfg.RatePerSec) || math.IsInf(cfg.RatePerSec, 0) || cfg.RatePerSec <= 0 {
			return nil, fmt.Errorf("ratelimit: tier %q rate_per_sec must be finite and positive", name)
		}
		if cfg.Burst <= 0 {
			return nil, fmt.Errorf("ratelimit: tier %q burst must be positive", name)
		}
		copiedTiers[name] = cfg
	}

	return &MemoryStore{
		limiters:         make(map[string]*clientLimiter),
		tiers:            copiedTiers,
		evictionInterval: evictionInterval,
		idleTTL:          idleTTL,
		now:              clock,
	}, nil
}

// Allow checks and consumes one token for tenantID under the configured tier.
func (s *MemoryStore) Allow(ctx context.Context, tenantID, tier string) (Decision, error) {
	if s == nil {
		return Decision{}, errors.New("ratelimit: store must not be nil")
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return Decision{}, err
		}
	}
	if strings.TrimSpace(tenantID) == "" {
		return Decision{}, errors.New("ratelimit: tenantID must not be empty")
	}

	tierCfg, ok := s.tiers[tier]
	if !ok {
		return Decision{}, fmt.Errorf("ratelimit: unknown tier %q", tier)
	}

	now := s.now()
	entry := s.getOrCreate(tenantID, tier, tierCfg, now)

	entry.mu.Lock()
	defer entry.mu.Unlock()

	res := entry.lim.ReserveN(now, 1)
	if !res.OK() {
		return Decision{}, fmt.Errorf("ratelimit: unable to reserve token for tenant %q", tenantID)
	}

	delay := res.DelayFrom(now)
	if delay > 0 {
		// Cancel denied reservations so throttled requests never drain future capacity.
		res.CancelAt(now)
		return Decision{
			Allowed:    false,
			Limit:      tierCfg.Burst,
			Remaining:  0,
			RetryAfter: delay,
		}, nil
	}

	remaining := max(0, int(math.Floor(entry.lim.TokensAt(now))))
	return Decision{
		Allowed:   true,
		Limit:     tierCfg.Burst,
		Remaining: remaining,
	}, nil
}

func (s *MemoryStore) getOrCreate(
	tenantID string,
	tier string,
	tierCfg config.TierConfig,
	now time.Time,
) *clientLimiter {
	nowUnix := now.UnixNano()

	s.mu.RLock()
	entry, ok := s.limiters[tenantID]
	if ok && entry.tier == tier {
		s.mu.RUnlock()
		entry.lastSeen.Store(nowUnix)
		return entry
	}
	s.mu.RUnlock()

	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok = s.limiters[tenantID]
	if ok && entry.tier == tier {
		entry.lastSeen.Store(nowUnix)
		return entry
	}

	entry = &clientLimiter{
		lim:  rate.NewLimiter(rate.Limit(tierCfg.RatePerSec), tierCfg.Burst),
		tier: tier,
	}
	entry.lastSeen.Store(nowUnix)
	s.limiters[tenantID] = entry
	return entry
}

// EvictIdle removes tenant limiters whose lastSeen timestamp is older than idleTTL relative to now.
func (s *MemoryStore) EvictIdle(now time.Time) int {
	if s == nil {
		return 0
	}

	cutoff := now.Add(-s.idleTTL).UnixNano()

	s.mu.Lock()
	defer s.mu.Unlock()

	evicted := 0
	for tenantID, entry := range s.limiters {
		if entry.lastSeen.Load() < cutoff {
			delete(s.limiters, tenantID)
			evicted++
		}
	}
	return evicted
}

// StartEviction runs periodic idle-limiter cleanup until ctx is canceled and closes the returned channel.
func (s *MemoryStore) StartEviction(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		panic("ratelimit: StartEviction requires non-nil context")
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(s.evictionInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.EvictIdle(s.now())
			}
		}
	}()

	return done
}

// Len reports the number of currently tracked tenant limiters.
func (s *MemoryStore) Len() int {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.limiters)
}

