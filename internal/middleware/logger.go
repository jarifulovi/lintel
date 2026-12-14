package middleware

import (
	"log/slog"
	"time"

	"github.com/gin-gonic/gin"
)

// AccessLogger emits structured JSON request logs without recording credentials or payloads.
func AccessLogger(logger *slog.Logger) gin.HandlerFunc {
	if logger == nil {
		panic("middleware: AccessLogger requires non-nil logger")
	}

	return func(c *gin.Context) {
		start := time.Now()
		c.Next()

		durationMs := float64(time.Since(start).Microseconds()) / 1000.0
		route := c.FullPath()
		if route == "" {
			route = c.Request.URL.Path
		}

		reqID, _ := RequestIDFromContext(c.Request.Context())
		tenantID, hasTenant := TenantIDFromContext(c.Request.Context())

		attrs := make([]slog.Attr, 0, 7)
		attrs = append(attrs, slog.String("request_id", reqID))
		if hasTenant {
			attrs = append(attrs, slog.String("tenant_id", tenantID))
		}
		attrs = append(attrs,
			slog.String("method", c.Request.Method),
			slog.String("route", route),
			slog.String("path", c.Request.URL.Path),
			slog.Int("status", c.Writer.Status()),
			slog.Float64("duration_ms", durationMs),
		)

		logger.LogAttrs(c.Request.Context(), slog.LevelInfo, "http request", attrs...)
	}
}

