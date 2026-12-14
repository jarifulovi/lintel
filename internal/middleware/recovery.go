package middleware

import (
	"errors"
	"log/slog"
	"net/http"
	"runtime/debug"

	"github.com/gin-gonic/gin"
)

// Recovery catches unexpected panics, logs structured diagnostics, and returns a safe 500 JSON error.
// http.ErrAbortHandler is re-panicked so ReverseProxy stream aborts propagate to net/http.Server.
func Recovery(logger *slog.Logger) gin.HandlerFunc {
	if logger == nil {
		panic("middleware: Recovery requires non-nil logger")
	}

	return func(c *gin.Context) {
		defer func() {
			rec := recover()
			if rec == nil {
				return
			}
			if err, ok := rec.(error); ok && errors.Is(err, http.ErrAbortHandler) {
				panic(rec)
			}

			reqID, _ := RequestIDFromContext(c.Request.Context())
			logger.ErrorContext(
				c.Request.Context(),
				"panic recovered",
				slog.String("request_id", reqID),
				slog.String("method", c.Request.Method),
				slog.String("path", c.Request.URL.Path),
				slog.Any("panic", rec),
				slog.String("stack", string(debug.Stack())),
			)

			if !c.Writer.Written() {
				c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
				return
			}
			c.Abort()
		}()

		c.Next()
	}
}

