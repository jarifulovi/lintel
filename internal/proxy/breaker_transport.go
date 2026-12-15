package proxy

import (
	"context"
	"errors"
	"net/http"

	"lintel/internal/circuitbreaker"
)

type breakerTransport struct {
	base    http.RoundTripper
	breaker circuitbreaker.Breaker
}

// NewBreakerTransport wraps base so outbound upstream requests are gated by breaker.
func NewBreakerTransport(base http.RoundTripper, breaker circuitbreaker.Breaker) (http.RoundTripper, error) {
	if base == nil {
		return nil, errors.New("proxy: base RoundTripper must not be nil")
	}
	if breaker == nil {
		return nil, errors.New("proxy: breaker must not be nil")
	}
	return &breakerTransport{
		base:    base,
		breaker: breaker,
	}, nil
}

func (t *breakerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	done, err := t.breaker.Allow()
	if err != nil {
		return nil, err
	}

	resp, err := t.base.RoundTrip(req)
	if err != nil {
		// Client-side body-cap aborts and caller/sibling cancellations are not upstream faults.
		if isClientAbortError(req.Context(), err) {
			done(true)
			return nil, err
		}
		done(false)
		return nil, err
	}

	if resp.StatusCode >= http.StatusInternalServerError {
		done(false)
	} else {
		done(true)
	}
	return resp, nil
}

func isClientAbortError(ctx context.Context, err error) bool {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return true
	}
	return ctx != nil && errors.Is(ctx.Err(), context.Canceled)
}

