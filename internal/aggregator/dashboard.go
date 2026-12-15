package aggregator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/sync/errgroup"

	"lintel/internal/circuitbreaker"
	"lintel/internal/middleware"
	"lintel/internal/proxy"
)

// DefaultMaxResponseBytes bounds each upstream JSON response read to 1 MiB.
const DefaultMaxResponseBytes int64 = 1 << 20

const statusClientClosedRequest = 499

var errUpstreamNotFound = errors.New("aggregator: upstream resource not found")

// UpstreamEndpoint identifies a target service base URL and HTTP client used for fan-out calls.
type UpstreamEndpoint struct {
	Name    string
	BaseURL *url.URL
	Client  *http.Client
}

// NewDashboardHandler creates the concurrent BFF route handler for GET /api/v1/dashboard/:userId.
func NewDashboardHandler(
	users UpstreamEndpoint,
	orders UpstreamEndpoint,
	timeout time.Duration,
	maxResponseBytes int64,
	policy FailurePolicy,
	logger *slog.Logger,
) (gin.HandlerFunc, error) {
	if err := validateEndpoint("users", users); err != nil {
		return nil, err
	}
	if err := validateEndpoint("orders", orders); err != nil {
		return nil, err
	}
	if timeout <= 0 {
		return nil, errors.New("aggregator: timeout must be positive")
	}
	if maxResponseBytes <= 0 {
		return nil, errors.New("aggregator: maxResponseBytes must be positive")
	}
	if policy == nil {
		return nil, errors.New("aggregator: policy must not be nil")
	}
	if logger == nil {
		return nil, errors.New("aggregator: logger must not be nil")
	}

	return func(c *gin.Context) {
		userID := strings.TrimSpace(c.Param("userId"))
		if userID == "" || strings.ContainsAny(userID, " \t\r\n/") {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user id"})
			return
		}

		aggCtx, cancel := context.WithTimeout(c.Request.Context(), timeout)
		defer cancel()

		userURL := buildUserURL(users.BaseURL, userID)
		ordersURL := buildOrdersURL(orders.BaseURL, userID)

		var userRes, ordersRes FetchResult
		g, gCtx := errgroup.WithContext(aggCtx)

		g.Go(func() error {
			data, err := fetchJSON(gCtx, users.Name, users.Client, userURL, maxResponseBytes)
			userRes = FetchResult{Data: data, Err: err}
			if err != nil && policy.FailFast() {
				return err
			}
			return nil
		})

		g.Go(func() error {
			data, err := fetchJSON(gCtx, orders.Name, orders.Client, ordersURL, maxResponseBytes)
			ordersRes = FetchResult{Data: data, Err: err}
			if err != nil && policy.FailFast() {
				return err
			}
			return nil
		})

		if waitErr := g.Wait(); waitErr != nil {
			respondError(c, logger, waitErr)
			return
		}

		merged, err := policy.Merge(userRes, ordersRes)
		if err != nil {
			respondError(c, logger, err)
			return
		}

		c.JSON(http.StatusOK, merged)
	}, nil
}

func validateEndpoint(role string, ep UpstreamEndpoint) error {
	if strings.TrimSpace(ep.Name) == "" {
		return fmt.Errorf("aggregator: %s endpoint name must not be empty", role)
	}
	if ep.BaseURL == nil || ep.BaseURL.Scheme == "" || ep.BaseURL.Host == "" {
		return fmt.Errorf("aggregator: %s endpoint requires valid BaseURL", role)
	}
	if ep.Client == nil {
		return fmt.Errorf("aggregator: %s endpoint requires non-nil Client", role)
	}
	return nil
}

func buildUserURL(base *url.URL, userID string) string {
	u := *base
	u.Path = strings.TrimRight(u.Path, "/") + "/users/" + url.PathEscape(userID)
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

func buildOrdersURL(base *url.URL, userID string) string {
	u := *base
	u.Path = strings.TrimRight(u.Path, "/") + "/orders"
	q := u.Query()
	q.Set("user_id", userID)
	u.RawQuery = q.Encode()
	u.Fragment = ""
	return u.String()
}

func fetchJSON(
	ctx context.Context,
	endpointName string,
	client *http.Client,
	targetURL string,
	maxResponseBytes int64,
) (json.RawMessage, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, fmt.Errorf("build %s request: %w", endpointName, err)
	}

	if reqID, ok := middleware.RequestIDFromContext(ctx); ok {
		req.Header.Set(middleware.HeaderRequestID, reqID)
	}
	if tenantID, ok := middleware.TenantIDFromContext(ctx); ok {
		req.Header.Set(proxy.HeaderTenantID, tenantID)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request %s: %w", endpointName, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%s: %w", endpointName, errUpstreamNotFound)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s returned status %d", endpointName, resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read %s response: %w", endpointName, err)
	}
	if int64(len(body)) > maxResponseBytes {
		return nil, fmt.Errorf("%s response exceeded %d bytes", endpointName, maxResponseBytes)
	}
	if !json.Valid(body) {
		return nil, fmt.Errorf("%s returned invalid json", endpointName)
	}

	return json.RawMessage(body), nil
}

func respondError(c *gin.Context, logger *slog.Logger, err error) {
	status, message := classifyAggregatorError(err)
	reqID, _ := middleware.RequestIDFromContext(c.Request.Context())

	logger.ErrorContext(
		c.Request.Context(),
		"dashboard aggregation error",
		slog.String("request_id", reqID),
		slog.Int("status", status),
		slog.String("error", err.Error()),
	)
	c.JSON(status, gin.H{"error": message})
}

func classifyAggregatorError(err error) (int, string) {
	if errors.Is(err, circuitbreaker.ErrCircuitOpen) {
		return http.StatusServiceUnavailable, "service unavailable"
	}

	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return http.StatusGatewayTimeout, "upstream timeout"
	}

	if errors.Is(err, errUpstreamNotFound) {
		return http.StatusNotFound, "not found"
	}

	if errors.Is(err, context.Canceled) {
		return statusClientClosedRequest, "client closed request"
	}

	return http.StatusBadGateway, "bad gateway"
}

