package observability

import (
	"io"
	"log/slog"
	"os"
)

// NewLogger creates a structured JSON slog.Logger writing to w at the specified level.
func NewLogger(w io.Writer, level slog.Level) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	handler := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level})
	return slog.New(handler)
}

