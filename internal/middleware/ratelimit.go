package middleware

import (
	"log/slog"
	"math"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"lintel/internal/ratelimit"
)

const (
	// HeaderRateLimitLimit reports the tenant tier's burst limit.
	HeaderRateLimitLimit = "X-RateLimit-Limit"
	// HeaderRateLimitRemaining reports remaining tokens available in the bucket.
	HeaderRateLimitRemaining = "X-RateLimit-Remaining"
	// HeaderRetryAfter reports seconds until a throttled caller can retry.
	HeaderRetryAfter = "Retry-After"
)

// RateLimit enforces per-tenant quotas via limiter, attaches standard rate-limit headers,
// and optionally notifies onReject when a request is throttled with 429.
func RateLimit(limiter ratelimit.Limiter, logger *slog.Logger, onReject func(tier, tenantID string)) gin.HandlerFunc {
	if limiter == nil {
		panic("middleware: RateLimit requires non-nil limiter")
	}
	if logger == nil {
		panic("middleware: RateLimit requires non-nil logger")
	}

	return func(c *gin.Context) {
		ctx := c.Request.Context()
		reqID, _ := RequestIDFromContext(ctx)

		tenantID, okID := TenantIDFromContext(ctx)
		tier, okTier := TenantTierFromContext(ctx)
		if !okID || !okTier {
			logger.ErrorContext(ctx, "rate limit missing tenant context", slog.String("request_id", reqID))
			c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
			return
		}

		decision, err := limiter.Allow(ctx, tenantID, tier)
		if err != nil {
			logger.ErrorContext(
				ctx,
				"rate limiter error",
				slog.String("request_id", reqID),
				slog.String("tenant_id", tenantID),
				slog.String("error", err.Error()),
			)
			c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
			return
		}

		c.Writer.Header().Set(HeaderRateLimitLimit, strconv.Itoa(decision.Limit))
		c.Writer.Header().Set(HeaderRateLimitRemaining, strconv.Itoa(decision.Remaining))

		if !decision.Allowed {
			if onReject != nil {
				onReject(tier, tenantID)
			}
			retryAfterSec := max(1, int(math.Ceil(decision.RetryAfter.Seconds())))
			c.Writer.Header().Set(HeaderRetryAfter, strconv.Itoa(retryAfterSec))
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{"error": "rate limit exceeded"})
			return
		}

		c.Next()
	}
}

