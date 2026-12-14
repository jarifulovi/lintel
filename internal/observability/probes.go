package observability

import (
	"net/http"
	"sync/atomic"

	"github.com/gin-gonic/gin"
)

// Readiness tracks whether the gateway is ready to accept incoming traffic.
type Readiness struct {
	ready atomic.Bool
}

// NewReadiness constructs a Readiness tracker initialized to initial.
func NewReadiness(initial bool) *Readiness {
	r := &Readiness{}
	r.ready.Store(initial)
	return r
}

// SetReady updates the readiness state atomically.
func (r *Readiness) SetReady(ready bool) {
	if r == nil {
		return
	}
	r.ready.Store(ready)
}

// IsReady reports whether the gateway is currently marked ready.
func (r *Readiness) IsReady() bool {
	if r == nil {
		return false
	}
	return r.ready.Load()
}

// HealthzHandler returns a Gin handler reporting process liveness.
func HealthzHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	}
}

// ReadyzHandler returns a Gin handler reporting traffic readiness based on r.
func ReadyzHandler(r *Readiness) gin.HandlerFunc {
	return func(c *gin.Context) {
		if r != nil && r.IsReady() {
			c.JSON(http.StatusOK, gin.H{"status": "ready"})
			return
		}
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not_ready"})
	}
}

