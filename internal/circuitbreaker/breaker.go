package circuitbreaker

import (
	"errors"
	"time"
)

// State represents the operational state of a circuit breaker.
type State int

const (
	// StateClosed allows all requests through while counting consecutive failures.
	StateClosed State = iota
	// StateOpen rejects requests immediately until the cooldown window expires.
	StateOpen
	// StateHalfOpen admits a bounded number of probe requests to test upstream recovery.
	StateHalfOpen
)

// String returns the human-readable state name.
func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// ErrCircuitOpen is returned when a circuit breaker short-circuits an upstream call.
var ErrCircuitOpen = errors.New("circuitbreaker: circuit is open")

// Breaker gates outbound upstream requests and tracks success/failure outcomes.
type Breaker interface {
	Allow() (done func(success bool), err error)
	State() State
}

// Config configures thresholds and cooldown timing for a circuit breaker.
type Config struct {
	FailureThreshold  int
	Cooldown          time.Duration
	HalfOpenMaxProbes int
}

// StateChangeFunc is invoked whenever a circuit breaker transitions between states.
type StateChangeFunc func(name string, from, to State)

