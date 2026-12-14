package middleware

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"

	"lintel/internal/auth"
)

// HeaderAPIKey is the HTTP header carrying the caller's API key.
const HeaderAPIKey = "X-API-Key"

// Auth validates X-API-Key via store and attaches verified tenant identity and tier to context.
func Auth(store auth.Store, logger *slog.Logger) gin.HandlerFunc {
	if store == nil {
		panic("middleware: Auth requires non-nil store")
	}
	if logger == nil {
		panic("middleware: Auth requires non-nil logger")
	}

	return func(c *gin.Context) {
		rawKey := c.GetHeader(HeaderAPIKey)
		tenant, err := store.Resolve(rawKey)
		if err != nil {
			switch {
			case errors.Is(err, auth.ErrMissingAPIKey):
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "missing api key"})
			case errors.Is(err, auth.ErrInvalidAPIKey):
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid api key"})
			default:
				reqID, _ := RequestIDFromContext(c.Request.Context())
				logger.ErrorContext(
					c.Request.Context(),
					"auth store error",
					slog.String("request_id", reqID),
					slog.String("error", err.Error()),
				)
				c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
			}
			return
		}

		ctx := WithTenantID(c.Request.Context(), tenant.ID)
		ctx = WithTenantTier(ctx, tenant.Tier)
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}

