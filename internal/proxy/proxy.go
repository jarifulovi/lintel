package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/gin-gonic/gin"

	"lintel/internal/circuitbreaker"
	"lintel/internal/middleware"
)

// HeaderTenantID is the trusted downstream header injected after tenant authentication.
const HeaderTenantID = "X-Tenant-Id"

const statusClientClosedRequest = 499

type contextKey int

const resolvedTargetKey contextKey = iota

// UpstreamResolver resolves the target base URL for an incoming proxy request.
type UpstreamResolver interface {
	Resolve(ctx context.Context) (*url.URL, error)
}

// StaticResolver resolves every request to a single validated upstream URL.
type StaticResolver struct {
	target url.URL
}

// NewStaticResolver constructs a StaticResolver for a validated http/https target URL.
func NewStaticResolver(target *url.URL) (*StaticResolver, error) {
	if target == nil || target.Scheme == "" || target.Host == "" {
		return nil, errors.New("proxy: static resolver requires a valid target URL with scheme and host")
	}
	return &StaticResolver{target: *target}, nil
}

// Resolve returns a copy of the configured static upstream URL.
func (r *StaticResolver) Resolve(_ context.Context) (*url.URL, error) {
	copied := r.target
	return &copied, nil
}

func withResolvedTarget(ctx context.Context, target *url.URL) context.Context {
	return context.WithValue(ctx, resolvedTargetKey, target)
}

func resolvedTargetFromContext(ctx context.Context) (*url.URL, bool) {
	if ctx == nil {
		return nil, false
	}
	target, ok := ctx.Value(resolvedTargetKey).(*url.URL)
	return target, ok && target != nil
}

// NewHandler creates a Gin handler backed by httputil.ReverseProxy using the modern Rewrite hook.
func NewHandler(
	upstreamName string,
	stripPrefix string,
	resolver UpstreamResolver,
	transport http.RoundTripper,
	pool httputil.BufferPool,
	logger *slog.Logger,
) (gin.HandlerFunc, error) {
	if strings.TrimSpace(upstreamName) == "" {
		return nil, errors.New("proxy: upstreamName must not be empty")
	}
	if resolver == nil {
		return nil, fmt.Errorf("proxy: upstream %q requires non-nil resolver", upstreamName)
	}
	if transport == nil {
		return nil, fmt.Errorf("proxy: upstream %q requires non-nil transport", upstreamName)
	}
	if logger == nil {
		return nil, fmt.Errorf("proxy: upstream %q requires non-nil logger", upstreamName)
	}

	rp := &httputil.ReverseProxy{
		Transport:  transport,
		BufferPool: pool,
		Rewrite: func(pr *httputil.ProxyRequest) {
			target, ok := resolvedTargetFromContext(pr.In.Context())
			if !ok {
				panic(fmt.Sprintf("proxy: missing resolved target for upstream %q", upstreamName))
			}

			stripPathPrefix(pr.Out.URL, stripPrefix)
			pr.SetURL(target)
			pr.SetXForwarded()

			// Scrub any client-supplied tenant header so only verified gateway identity propagates.
			pr.Out.Header.Del(HeaderTenantID)
			if tenantID, ok := middleware.TenantIDFromContext(pr.In.Context()); ok {
				pr.Out.Header.Set(HeaderTenantID, tenantID)
			}
			if reqID, ok := middleware.RequestIDFromContext(pr.In.Context()); ok {
				pr.Out.Header.Set(middleware.HeaderRequestID, reqID)
			}
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			status, message := classifyProxyError(err)
			reqID, _ := middleware.RequestIDFromContext(r.Context())

			logger.ErrorContext(
				r.Context(),
				"proxy upstream error",
				slog.String("upstream", upstreamName),
				slog.String("request_id", reqID),
				slog.Int("status", status),
				slog.String("error", err.Error()),
			)

			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
		},
	}

	return func(c *gin.Context) {
		target, err := resolver.Resolve(c.Request.Context())
		if err != nil {
			reqID, _ := middleware.RequestIDFromContext(c.Request.Context())
			logger.ErrorContext(
				c.Request.Context(),
				"upstream resolution failed",
				slog.String("upstream", upstreamName),
				slog.String("request_id", reqID),
				slog.String("error", err.Error()),
			)
			c.AbortWithStatusJSON(http.StatusBadGateway, gin.H{"error": "bad gateway"})
			return
		}

		ctx := withResolvedTarget(c.Request.Context(), target)
		rp.ServeHTTP(proxyResponseWriter{w: c.Writer}, c.Request.WithContext(ctx))
	}, nil
}

// proxyResponseWriter hides gin.ResponseWriter's deprecated http.CloseNotifier
// implementation (which panics when the underlying writer, such as httptest.ResponseRecorder,
// does not implement CloseNotify) while preserving status tracking and streaming flushes.
type proxyResponseWriter struct {
	w gin.ResponseWriter
}

func (p proxyResponseWriter) Header() http.Header         { return p.w.Header() }
func (p proxyResponseWriter) Write(b []byte) (int, error) { return p.w.Write(b) }
func (p proxyResponseWriter) WriteHeader(code int)        { p.w.WriteHeader(code) }
func (p proxyResponseWriter) Flush()                      { p.w.Flush() }
func (p proxyResponseWriter) Unwrap() http.ResponseWriter { return p.w }

func stripPathPrefix(u *url.URL, stripPrefix string) {
	if u == nil || stripPrefix == "" {
		return
	}
	if u.Path != stripPrefix && !strings.HasPrefix(u.Path, stripPrefix+"/") {
		return
	}

	u.Path = strings.TrimPrefix(u.Path, stripPrefix)
	if u.Path == "" {
		u.Path = "/"
	}

	if u.RawPath != "" {
		if u.RawPath == stripPrefix || strings.HasPrefix(u.RawPath, stripPrefix+"/") {
			u.RawPath = strings.TrimPrefix(u.RawPath, stripPrefix)
			if u.RawPath == "" {
				u.RawPath = "/"
			}
		} else {
			u.RawPath = ""
		}
	}
}

func classifyProxyError(err error) (int, string) {
	if errors.Is(err, circuitbreaker.ErrCircuitOpen) {
		return http.StatusServiceUnavailable, "service unavailable"
	}

	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		return http.StatusRequestEntityTooLarge, "request body too large"
	}

	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return http.StatusGatewayTimeout, "upstream timeout"
	}

	if errors.Is(err, context.Canceled) {
		return statusClientClosedRequest, "client closed request"
	}

	return http.StatusBadGateway, "bad gateway"
}
