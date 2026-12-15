package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"time"

	"github.com/gin-gonic/gin"

	"lintel/internal/aggregator"
	"lintel/internal/auth"
	"lintel/internal/circuitbreaker"
	"lintel/internal/config"
	"lintel/internal/middleware"
	"lintel/internal/observability"
	"lintel/internal/proxy"
	"lintel/internal/ratelimit"
)

const defaultProxyBufferSize = 32 * 1024

// Server coordinates the HTTP listener, Gin router, reverse proxies, and graceful shutdown.
type Server struct {
	cfg         *config.Config
	logger      *slog.Logger
	router      *gin.Engine
	httpServer  *http.Server
	readiness   *observability.Readiness
	metrics     *observability.Metrics
	rateLimiter *ratelimit.MemoryStore
	transports  []*http.Transport
}

// New validates cfg and wires the Gin router, middleware stack, probes, and upstream proxies.
func New(cfg *config.Config, logger *slog.Logger) (*Server, error) {
	if cfg == nil {
		return nil, errors.New("server: config must not be nil")
	}
	if logger == nil {
		return nil, errors.New("server: logger must not be nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("server: invalid config: %w", err)
	}

	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(middleware.RequestID(), middleware.Recovery(logger))
	router.NoRoute(func(c *gin.Context) {
		c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
	})

	authStore, err := auth.NewStaticStore(cfg.Tenants)
	if err != nil {
		return nil, fmt.Errorf("server: init auth store: %w", err)
	}

	rateLimiter, err := ratelimit.NewMemoryStore(cfg.Tiers, cfg.RateLimiter.EvictionInterval, cfg.RateLimiter.IdleTTL)
	if err != nil {
		return nil, fmt.Errorf("server: init rate limiter: %w", err)
	}

	metrics := observability.NewMetrics(cfg.Metrics.IncludeTenantLabel)
	readiness := observability.NewReadiness(false)
	router.GET("/healthz", observability.HealthzHandler())
	router.GET("/readyz", observability.ReadyzHandler(readiness))
	router.GET("/metrics", observability.MetricsHandler(metrics))

	proxyGroup := router.Group("")
	proxyGroup.Use(
		middleware.AccessLogger(logger),
		middleware.Metrics(metrics),
		middleware.BodyLimit(cfg.Server.MaxBodyBytes),
		middleware.Auth(authStore, logger),
		middleware.RateLimit(rateLimiter, logger, metrics.RecordRateLimitRejection),
	)

	bufferPool := proxy.NewBufferPool(defaultProxyBufferSize)
	transports, registered, err := registerUpstreams(proxyGroup, cfg.Upstreams, bufferPool, metrics, logger)
	if err != nil {
		return nil, err
	}

	if err := registerDashboard(proxyGroup, registered, cfg.Aggregator.DashboardTimeout, logger); err != nil {
		return nil, err
	}

	httpServer := &http.Server{
		Addr:              cfg.Server.Addr,
		Handler:           router,
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout,
		WriteTimeout:      cfg.Server.WriteTimeout,
		IdleTimeout:       cfg.Server.IdleTimeout,
	}

	return &Server{
		cfg:         cfg,
		logger:      logger,
		router:      router,
		httpServer:  httpServer,
		readiness:   readiness,
		metrics:     metrics,
		rateLimiter: rateLimiter,
		transports:  transports,
	}, nil
}

type registeredUpstream struct {
	target    *url.URL
	transport http.RoundTripper
}

func registerUpstreams(
	group *gin.RouterGroup,
	upstreams map[string]config.UpstreamConfig,
	bufferPool httputil.BufferPool,
	metrics *observability.Metrics,
	logger *slog.Logger,
) ([]*http.Transport, map[string]registeredUpstream, error) {
	names := make([]string, 0, len(upstreams))
	for name := range upstreams {
		names = append(names, name)
	}
	slices.Sort(names)

	transports := make([]*http.Transport, 0, len(names))
	registered := make(map[string]registeredUpstream, len(names))
	for _, name := range names {
		u := upstreams[name]
		targetURL, err := url.Parse(u.Target)
		if err != nil {
			return nil, nil, fmt.Errorf("server: parse upstream %q target: %w", name, err)
		}

		resolver, err := proxy.NewStaticResolver(targetURL)
		if err != nil {
			return nil, nil, fmt.Errorf("server: build resolver for upstream %q: %w", name, err)
		}

		cb, err := circuitbreaker.New(name, circuitbreaker.Config{
			FailureThreshold:  u.CircuitBreaker.FailureThreshold,
			Cooldown:          u.CircuitBreaker.Cooldown,
			HalfOpenMaxProbes: u.CircuitBreaker.HalfOpenMaxProbes,
		}, func(upstream string, from, to circuitbreaker.State) {
			metrics.SetBreakerState(upstream, int(to))
			metrics.RecordBreakerTransition(upstream, from.String(), to.String())
			logger.Warn(
				"circuit breaker state transition",
				slog.String("upstream", upstream),
				slog.String("from", from.String()),
				slog.String("to", to.String()),
			)
		})
		if err != nil {
			return nil, nil, fmt.Errorf("server: build circuit breaker for upstream %q: %w", name, err)
		}
		metrics.SetBreakerState(name, int(circuitbreaker.StateClosed))

		transport := proxy.NewTransport(u.ResponseHeaderTimeout)
		transports = append(transports, transport)

		breakerRT, err := proxy.NewBreakerTransport(transport, cb)
		if err != nil {
			return nil, nil, fmt.Errorf("server: build breaker transport for upstream %q: %w", name, err)
		}

		handler, err := proxy.NewHandler(name, u.StripPrefix, resolver, breakerRT, bufferPool, logger)
		if err != nil {
			return nil, nil, fmt.Errorf("server: build handler for upstream %q: %w", name, err)
		}

		registered[name] = registeredUpstream{
			target:    targetURL,
			transport: breakerRT,
		}

		if u.Prefix == "/" {
			group.Any("/*path", handler)
			continue
		}
		group.Any(u.Prefix, handler)
		group.Any(u.Prefix+"/*path", handler)
	}

	return transports, registered, nil
}

func registerDashboard(
	group *gin.RouterGroup,
	registered map[string]registeredUpstream,
	timeout time.Duration,
	logger *slog.Logger,
) error {
	users, hasUsers := registered["users"]
	orders, hasOrders := registered["orders"]
	if !hasUsers || !hasOrders {
		return nil
	}

	usersEP := aggregator.UpstreamEndpoint{
		Name:    "users",
		BaseURL: users.target,
		Client:  &http.Client{Transport: users.transport},
	}
	ordersEP := aggregator.UpstreamEndpoint{
		Name:    "orders",
		BaseURL: orders.target,
		Client:  &http.Client{Transport: orders.transport},
	}

	handler, err := aggregator.NewDashboardHandler(
		usersEP,
		ordersEP,
		timeout,
		aggregator.DefaultMaxResponseBytes,
		aggregator.StrictPolicy{},
		logger,
	)
	if err != nil {
		return fmt.Errorf("server: build dashboard aggregator: %w", err)
	}

	group.GET("/api/v1/dashboard/:userId", handler)
	return nil
}

// Router returns the underlying Gin engine for in-process testing.
func (s *Server) Router() *gin.Engine {
	return s.router
}

// Readiness returns the server's atomic readiness state handle.
func (s *Server) Readiness() *observability.Readiness {
	return s.readiness
}

// Metrics returns the server's Prometheus metrics collector.
func (s *Server) Metrics() *observability.Metrics {
	return s.metrics
}

// Run binds the configured TCP address and serves until ctx is canceled or a fatal error occurs.
func (s *Server) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.httpServer.Addr)
	if err != nil {
		return fmt.Errorf("server: listen on %q: %w", s.httpServer.Addr, err)
	}
	return s.Serve(ctx, ln)
}

// Serve accepts connections on ln and executes ordered graceful shutdown when ctx is canceled.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	if ln == nil {
		return errors.New("server: listener must not be nil")
	}

	evictionCtx, stopEviction := context.WithCancel(context.Background())
	evictionDone := s.rateLimiter.StartEviction(evictionCtx)

	s.readiness.SetReady(true)
	s.logger.Info("gateway listening", slog.String("addr", ln.Addr().String()))

	errCh := make(chan error, 1)
	go func() {
		err := s.httpServer.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		errCh <- err
	}()

	select {
	case err := <-errCh:
		s.readiness.SetReady(false)
		stopEviction()
		<-evictionDone
		s.closeIdleConnections()
		return err
	case <-ctx.Done():
		s.logger.Info("shutdown signal received")
		return s.shutdown(errCh, stopEviction, evictionDone)
	}
}

func (s *Server) shutdown(errCh <-chan error, stopEviction context.CancelFunc, evictionDone <-chan struct{}) error {
	// 1. Flip readiness so load balancers stop routing new traffic.
	s.readiness.SetReady(false)

	// 2. Drain active HTTP/proxy requests within shutdown_timeout.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), s.cfg.Server.ShutdownTimeout)
	defer cancel()

	shutdownErr := s.httpServer.Shutdown(shutdownCtx)
	serveErr := <-errCh

	// 3. Stop background rate-limiter TTL eviction goroutine cleanly.
	stopEviction()
	<-evictionDone

	// 4. Release idle upstream TCP connections.
	s.closeIdleConnections()

	if shutdownErr != nil {
		return fmt.Errorf("server: graceful shutdown: %w", shutdownErr)
	}
	if serveErr != nil {
		return fmt.Errorf("server: serve loop: %w", serveErr)
	}

	s.logger.Info("gateway stopped cleanly")
	return nil
}

func (s *Server) closeIdleConnections() {
	for _, t := range s.transports {
		t.CloseIdleConnections()
	}
}
