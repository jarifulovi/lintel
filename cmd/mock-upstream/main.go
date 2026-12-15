package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type chaosState struct {
	ordersDown atomic.Bool
	delayNs    atomic.Int64
}

func (c *chaosState) toggleOrdersDown() bool {
	for {
		cur := c.ordersDown.Load()
		next := !cur
		if c.ordersDown.CompareAndSwap(cur, next) {
			return next
		}
	}
}

func resolveDelay(r *http.Request, chaos *chaosState) (time.Duration, error) {
	if raw := r.URL.Query().Get("delay"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			return 0, errors.New("invalid delay duration")
		}
		return d, nil
	}
	return time.Duration(chaos.delayNs.Load()), nil
}

func waitWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func newUsersHandler(chaos *chaosState) http.Handler {
	mux := http.NewServeMux()
	handleUser := func(w http.ResponseWriter, r *http.Request) {
		delay, err := resolveDelay(r, chaos)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if !waitWithContext(r.Context(), delay) {
			return
		}

		userID := r.PathValue("id")
		if userID == "" {
			userID = "default"
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id":         userID,
			"name":       "User " + userID,
			"plan":       "active",
			"tenant":     r.Header.Get("X-Tenant-Id"),
			"request_id": r.Header.Get("X-Request-Id"),
		})
	}

	mux.HandleFunc("GET /users", handleUser)
	mux.HandleFunc("GET /users/{id}", handleUser)
	return mux
}

func newOrdersHandler(chaos *chaosState, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /orders", func(w http.ResponseWriter, r *http.Request) {
		delay, err := resolveDelay(r, chaos)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if !waitWithContext(r.Context(), delay) {
			return
		}
		if chaos.ordersDown.Load() {
			writeJSON(w, http.StatusInternalServerError, map[string]string{
				"error": "orders upstream simulated failure",
			})
			return
		}

		userID := r.URL.Query().Get("user_id")
		if userID == "" {
			userID = "all"
		}
		writeJSON(w, http.StatusOK, []map[string]any{
			{
				"id":         "ord-101",
				"user_id":    userID,
				"total":      49.50,
				"status":     "shipped",
				"tenant":     r.Header.Get("X-Tenant-Id"),
				"request_id": r.Header.Get("X-Request-Id"),
			},
		})
	})

	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		delay, err := resolveDelay(r, chaos)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if !waitWithContext(r.Context(), delay) {
			return
		}
		if chaos.ordersDown.Load() {
			writeJSON(w, http.StatusInternalServerError, map[string]string{
				"error": "orders upstream simulated failure",
			})
			return
		}

		orderID := r.PathValue("id")
		writeJSON(w, http.StatusOK, map[string]any{
			"id":         orderID,
			"total":      49.50,
			"status":     "shipped",
			"tenant":     r.Header.Get("X-Tenant-Id"),
			"request_id": r.Header.Get("X-Request-Id"),
		})
	})

	mux.HandleFunc("POST /chaos/toggle-orders-down", func(w http.ResponseWriter, _ *http.Request) {
		down := chaos.toggleOrdersDown()
		if logger != nil {
			logger.Warn("chaos orders state toggled", slog.Bool("orders_down", down))
		}
		writeJSON(w, http.StatusOK, map[string]bool{"orders_down": down})
	})

	mux.HandleFunc("POST /chaos/delay", func(w http.ResponseWriter, r *http.Request) {
		msRaw := r.URL.Query().Get("ms")
		ms, err := strconv.ParseInt(msRaw, 10, 64)
		if err != nil || ms < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "ms must be a non-negative integer"})
			return
		}
		chaos.delayNs.Store(ms * int64(time.Millisecond))
		if logger != nil {
			logger.Info("chaos global delay updated", slog.Int64("delay_ms", ms))
		}
		writeJSON(w, http.StatusOK, map[string]int64{"delay_ms": ms})
	})

	mux.HandleFunc("GET /chaos/status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"orders_down": chaos.ordersDown.Load(),
			"delay_ms":    chaos.delayNs.Load() / int64(time.Millisecond),
		})
	})

	return mux
}

func main() {
	usersAddr := flag.String("users-addr", ":9001", "listen address for mock users service")
	ordersAddr := flag.String("orders-addr", ":9002", "listen address for mock orders service")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	chaos := &chaosState{}

	usersLn, err := net.Listen("tcp", *usersAddr)
	if err != nil {
		logger.Error("failed to bind users listener", slog.String("addr", *usersAddr), slog.String("error", err.Error()))
		os.Exit(1)
	}
	ordersLn, err := net.Listen("tcp", *ordersAddr)
	if err != nil {
		_ = usersLn.Close()
		logger.Error("failed to bind orders listener", slog.String("addr", *ordersAddr), slog.String("error", err.Error()))
		os.Exit(1)
	}

	usersSrv := &http.Server{
		Handler:           newUsersHandler(chaos),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	ordersSrv := &http.Server{
		Handler:           newOrdersHandler(chaos, logger),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 2)
	var wg sync.WaitGroup
	startServer := func(name string, srv *http.Server, ln net.Listener) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			logger.Info("mock upstream listening", slog.String("service", name), slog.String("addr", ln.Addr().String()))
			if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
				errCh <- serveErr
			}
		}()
	}

	startServer("users", usersSrv, usersLn)
	startServer("orders", ordersSrv, ordersLn)

	exitCode := 0
	select {
	case <-ctx.Done():
		logger.Info("mock upstream shutting down")
	case serveErr := <-errCh:
		logger.Error("mock upstream server error", slog.String("error", serveErr.Error()))
		exitCode = 1
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_ = usersSrv.Shutdown(shutdownCtx)
	_ = ordersSrv.Shutdown(shutdownCtx)
	wg.Wait()

	if exitCode != 0 {
		os.Exit(exitCode)
	}
}

