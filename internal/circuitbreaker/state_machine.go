package circuitbreaker

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// StateMachine is a mutex-protected, generation-guarded Closed/Open/Half-Open circuit breaker.
type StateMachine struct {
	name     string
	cfg      Config
	onChange StateChangeFunc
	now      func() time.Time

	mu                  sync.Mutex
	state               State
	generation          uint64
	consecutiveFailures int
	openedAt            time.Time
	halfOpenInFlight    int
	halfOpenSuccesses   int
}

// New constructs a StateMachine circuit breaker for the named upstream service.
func New(name string, cfg Config, onChange StateChangeFunc) (*StateMachine, error) {
	return newWithClock(name, cfg, onChange, time.Now)
}

func newWithClock(
	name string,
	cfg Config,
	onChange StateChangeFunc,
	clock func() time.Time,
) (*StateMachine, error) {
	if strings.TrimSpace(name) == "" {
		return nil, errors.New("circuitbreaker: name must not be empty")
	}
	if cfg.FailureThreshold <= 0 {
		return nil, fmt.Errorf("circuitbreaker: %q failure_threshold must be positive", name)
	}
	if cfg.Cooldown <= 0 {
		return nil, fmt.Errorf("circuitbreaker: %q cooldown must be positive", name)
	}
	if cfg.HalfOpenMaxProbes <= 0 {
		return nil, fmt.Errorf("circuitbreaker: %q half_open_max_probes must be positive", name)
	}
	if clock == nil {
		return nil, errors.New("circuitbreaker: clock must not be nil")
	}

	return &StateMachine{
		name:     name,
		cfg:      cfg,
		onChange: onChange,
		now:      clock,
		state:    StateClosed,
	}, nil
}

// Allow checks whether a request may proceed and returns an idempotent completion callback.
func (m *StateMachine) Allow() (func(bool), error) {
	if m == nil {
		return nil, errors.New("circuitbreaker: breaker must not be nil")
	}

	var transitioned bool
	var from, to State

	m.mu.Lock()
	if m.state == StateOpen {
		if m.now().Sub(m.openedAt) < m.cfg.Cooldown {
			m.mu.Unlock()
			return nil, fmt.Errorf("%w: %s", ErrCircuitOpen, m.name)
		}
		from = StateOpen
		to = StateHalfOpen
		transitioned = true
		m.state = StateHalfOpen
		m.generation++
		m.halfOpenInFlight = 0
		m.halfOpenSuccesses = 0
	}

	if m.state == StateHalfOpen {
		if m.halfOpenInFlight+m.halfOpenSuccesses >= m.cfg.HalfOpenMaxProbes {
			m.mu.Unlock()
			return nil, fmt.Errorf("%w: %s (half-open probe cap reached)", ErrCircuitOpen, m.name)
		}
		m.halfOpenInFlight++
	}

	gen := m.generation
	m.mu.Unlock()

	if transitioned && m.onChange != nil {
		m.onChange(m.name, from, to)
	}

	var once sync.Once
	return func(success bool) {
		once.Do(func() {
			m.finish(gen, success)
		})
	}, nil
}

func (m *StateMachine) finish(gen uint64, success bool) {
	var transitioned bool
	var from, to State

	m.mu.Lock()
	if gen != m.generation {
		// Ignore completions from an earlier state generation to prevent stale state corruption.
		m.mu.Unlock()
		return
	}

	switch m.state {
	case StateClosed:
		if success {
			m.consecutiveFailures = 0
		} else {
			m.consecutiveFailures++
			if m.consecutiveFailures >= m.cfg.FailureThreshold {
				from = StateClosed
				to = StateOpen
				transitioned = true
				m.state = StateOpen
				m.generation++
				m.consecutiveFailures = 0
				m.openedAt = m.now()
			}
		}

	case StateHalfOpen:
		if m.halfOpenInFlight > 0 {
			m.halfOpenInFlight--
		}
		if !success {
			from = StateHalfOpen
			to = StateOpen
			transitioned = true
			m.state = StateOpen
			m.generation++
			m.halfOpenInFlight = 0
			m.halfOpenSuccesses = 0
			m.openedAt = m.now()
		} else {
			m.halfOpenSuccesses++
			if m.halfOpenSuccesses >= m.cfg.HalfOpenMaxProbes {
				from = StateHalfOpen
				to = StateClosed
				transitioned = true
				m.state = StateClosed
				m.generation++
				m.consecutiveFailures = 0
				m.halfOpenInFlight = 0
				m.halfOpenSuccesses = 0
			}
		}
	}
	m.mu.Unlock()

	if transitioned && m.onChange != nil {
		m.onChange(m.name, from, to)
	}
}

// State reports the current breaker state, accounting for elapsed cooldowns.
func (m *StateMachine) State() State {
	if m == nil {
		return StateClosed
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.state == StateOpen && m.now().Sub(m.openedAt) >= m.cfg.Cooldown {
		return StateHalfOpen
	}
	return m.state
}

