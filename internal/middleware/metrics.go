package middleware

import (
	"time"

	"github.com/gin-gonic/gin"

	"lintel/internal/observability"
)

// Metrics records request totals and latency distributions without exploding route cardinality.
func Metrics(m *observability.Metrics) gin.HandlerFunc {
	if m == nil {
		panic("middleware: Metrics requires non-nil metrics")
	}

	return func(c *gin.Context) {
		start := time.Now()
		c.Next()

		route := c.FullPath()
		if route == "" {
			route = "unmatched"
		}

		tenantID, _ := TenantIDFromContext(c.Request.Context())
		m.RecordHTTPRequest(c.Request.Method, route, c.Writer.Status(), tenantID, time.Since(start))
	}
}

