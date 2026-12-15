package aggregator

import "encoding/json"

// FetchResult holds the raw JSON payload or error returned by a single upstream call.
type FetchResult struct {
	Data json.RawMessage
	Err  error
}

// DashboardResponse represents the merged BFF payload returned by /api/v1/dashboard/:userId.
type DashboardResponse struct {
	User     json.RawMessage `json:"user"`
	Orders   json.RawMessage `json:"orders"`
	Degraded []string        `json:"degraded,omitempty"`
}

// FailurePolicy controls whether fan-out aborts on first error and how results are merged.
type FailurePolicy interface {
	FailFast() bool
	Merge(user, orders FetchResult) (DashboardResponse, error)
}

// StrictPolicy cancels sibling calls on first failure and requires all upstreams to succeed.
type StrictPolicy struct{}

// FailFast returns true so errgroup aborts in-flight sibling calls immediately on error.
func (StrictPolicy) FailFast() bool {
	return true
}

// Merge returns both upstream payloads or the first encountered error.
func (StrictPolicy) Merge(user, orders FetchResult) (DashboardResponse, error) {
	if user.Err != nil {
		return DashboardResponse{}, user.Err
	}
	if orders.Err != nil {
		return DashboardResponse{}, orders.Err
	}
	return DashboardResponse{
		User:   user.Data,
		Orders: orders.Data,
	}, nil
}

