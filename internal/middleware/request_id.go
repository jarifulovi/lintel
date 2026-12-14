package middleware

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"

	"github.com/gin-gonic/gin"
)

// HeaderRequestID is the HTTP header used to correlate requests across services.
const HeaderRequestID = "X-Request-Id"

const maxRequestIDLength = 128

// RequestID preserves a safe inbound X-Request-Id or generates a 128-bit hex ID,
// propagating it through both the response header and request context.
func RequestID() gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.GetHeader(HeaderRequestID)
		if !isValidRequestID(id) {
			id = generateRequestID()
		}

		c.Request = c.Request.WithContext(WithRequestID(c.Request.Context(), id))
		c.Writer.Header().Set(HeaderRequestID, id)
		c.Next()
	}
}

func isValidRequestID(id string) bool {
	if id == "" || len(id) > maxRequestIDLength {
		return false
	}
	for i := range len(id) {
		b := id[i]
		if b < 0x21 || b > 0x7e {
			return false
		}
	}
	return true
}

func generateRequestID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		panic(fmt.Sprintf("middleware: failed to generate request id: %v", err))
	}
	return hex.EncodeToString(buf[:])
}

