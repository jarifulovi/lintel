package ratelimit

import (
	"context"
	"time"
)

// Decision captures the outcome and quota metadata of a rate-limit check.
type Decision struct {
	Allowed    bool
	Limit      int
	Remaining  int
	RetryAfter time.Duration
}

// Limiter evaluates whether a tenant request within a tier should be admitted.
type Limiter interface {
	Allow(ctx context.Context, tenantID, tier string) (Decision, error)
}

