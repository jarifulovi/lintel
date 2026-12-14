# Lintel — Project Context & Architectural Blueprint

> **A load-bearing, multi-tenant API Gateway, Reverse Proxy, and Resilience Layer in Go (Gin).**

In architecture, a **lintel** is the horizontal structural beam spanning an opening—bearing the weight from above so the passage underneath never collapses. **Lintel** serves the same purpose at the edge of a distributed backend: authenticating callers, enforcing per-tenant traffic quotas, isolating degraded upstream services, and aggregating microservice calls under strict latency and memory budgets.

> **Document Role:** Living engineering context & design specification used while building Lintel. A separate user-facing GitHub `README.md` will be authored once core milestones are implemented.

---

## 1. Core Philosophy ("Load-Bearing by Design")

Every architectural and code decision in Lintel is anchored to six principles:

1. **Bounded Everything**
   Every resource has an explicit ceiling: pooled upstream connections (`http.Transport`), strict server and upstream timeouts, request body limits (`http.MaxBytesReader`), strictly capped concurrent half-open circuit probes, and TTL-evicted rate-limiter state so memory cannot grow unbounded.
2. **Fail Fast, Isolate Blast Radius**
   One noisy tenant must never starve another; one degraded upstream must never exhaust gateway goroutines. Authentication rejects invalid requests before allocating rate-limiter state, rate limiters shed excess traffic with `429`, and per-upstream circuit breakers short-circuit failing dependencies with `503`.
3. **Zero-Trust at the Edge**
   Client-supplied forwarding headers are never trusted. Lintel uses Go's modern `httputil.ReverseProxy.Rewrite` hook to strip hop-by-hop headers and prevent `X-Forwarded-*` spoofing, verifies hashed API keys in constant time (`crypto/subtle`), never logs credentials, and injects verified identity (`X-Tenant-Id`) and correlation (`X-Request-Id`) headers downstream so upstreams remain stateless.
4. **Lightweight, Easy to Adopt, Low Overhead**
   Lintel compiles to a single static Go binary (`CGO_ENABLED=0`) backed only by `config.yaml`—no Redis, databases, or sidecar stacks required to build, run, or verify. Designed as a drop-in network service/daemon (systemd, container, or Kubernetes) with minimal CPU/RAM overhead, `gin.ReleaseMode` by default, zero-dependency metrics, and native `GOMEMLIMIT`/`GOMAXPROCS` friendliness. External packages are kept strictly minimal and earned.
5. **Extensible Seams, Not Premature Abstractions**
   Auth, rate limiting, circuit breaking, and aggregation sit behind small, idiomatic Go interfaces so future distributed or domain-specific capabilities plug in with zero handler rewrites—without building unused abstractions or complex infrastructure today.
6. **Verified Under Chaos, Not Just Happy Paths**
   Correctness is proven continuously with Go's race detector (`go test -race ./...`), microbenchmarks, `httptest` E2E integration tests, and a built-in chaos & load simulator measuring real `p50`/`p95`/`p99` latencies and circuit-breaker trip/recovery timing.

---

## 2. Dependency & Infrastructure Discipline

To keep Lintel fast, auditable, and easy to run anywhere:

- **Core Runtime Infrastructure:** None beyond the Go binary itself and a YAML config file.
- **Planned External Go Dependencies (Lean Budget):**
  - `github.com/gin-gonic/gin` — HTTP routing & middleware chain.
  - `golang.org/x/time/rate` — Standard Go token-bucket limiter.
  - `golang.org/x/sync/errgroup` — Structured concurrent fan-out with fail-fast cancellation.
  - `gopkg.in/yaml.v3` — Configuration parsing.
- **Standard Library for Everything Else:** `net/http/httputil`, `log/slog`, `context`, `sync`, `sync/atomic`, `crypto/sha256`, `crypto/subtle`, `os/signal`, `testing`, `net/http/httptest`.
- **Metrics Without Bloat:** Start with a lightweight, zero-dependency Prometheus text-format exporter (`internal/observability`) using atomic counters/gauges and fixed latency buckets—avoiding heavy telemetry SDKs unless a concrete requirement justifies them later.
- **No Unnecessary Packages:** No DI frameworks, no config mega-libraries (e.g., Viper), no ORMs, and no speculative sub-packages.

---

## 3. Request Pipeline Architecture

Every incoming HTTP request travels through a strict, ordered chain of layers:

```text
Client Request
      │
      ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ 1. Ingress, Safety & Observability Middleware                           │
│    • Panic recovery & request body cap (http.MaxBytesReader)            │
│    • Generates / sanitizes & propagates X-Request-Id                    │
│    • Emits structured JSON logs (log/slog) & updates /metrics           │
├─────────────────────────────────────────────────────────────────────────┤
│ 2. Auth & Tenant Resolution Middleware                                  │
│    • Hashes incoming X-API-Key (SHA-256) & matches in constant time     │
│    • Resolves tenant_id & plan tier (free | pro) into request context   │
│    • Fails fast with 401 Unauthorized (before limiter allocation)       │
├─────────────────────────────────────────────────────────────────────────┤
│ 3. Per-Tenant Tiered Rate Limiter Middleware                            │
│    • Token-bucket lookup by tenant_id (golang.org/x/time/rate)          │
│    • Background TTL eviction prevents unbounded memory growth           │
│    • Emits X-RateLimit-Limit, X-RateLimit-Remaining, Retry-After        │
│    • Sheds excess load immediately with 429 Too Many Requests           │
├─────────────────────────────────────────────────────────────────────────┤
│ 4. Routing & Execution Layer (Two Paths)                                │
│                                                                         │
│    ├──► Standard Reverse Proxy  (/api/v1/users/*, /api/v1/orders/*)     │
│    │     • Checks Per-Upstream Circuit Breaker (Closed/Open/Half-Open)  │
│    │     • Rewrites path & sets X-Forwarded-*, X-Tenant-Id, X-Request-Id│
│    │     • Forwards via tuned, connection-pooled http.Transport         │
│    │     • Trips breaker on 5xx / transport timeouts (never on 4xx)     │
│    │                                                                    │
│    └──► Concurrent BFF Fan-Out Aggregator  (/api/v1/dashboard/:userId)  │
│          • Fans out to Users + Orders concurrently via errgroup         │
│          • Enforces strict aggregate context.WithTimeout                │
│          • Routes calls through the same per-upstream circuit breakers  │
│          • Cancels in-flight sibling calls immediately on failure       │
└─────────────────────────────────────────────────────────────────────────┘
```

Operational endpoints (mounted outside tenant auth/rate-limit middleware):
- `GET /healthz` — Liveness probe (`200 OK`).
- `GET /readyz` — Readiness probe (config validated, server accepting traffic; flips during graceful shutdown).
- `GET /metrics` — Prometheus exposition format (request totals by route/status/tenant, latency histograms, rate-limit rejections, circuit-breaker states & transitions).
- **Network Restriction Note:** Do not expose `/metrics` (and ideally probes) on public ingress in production—bind them to a separate internal/admin listener (e.g., localhost / private network only) or restrict access at the firewall/load balancer to prevent public scraping or abuse.

---

## 4. Adopted Core Specification (MVP)

### Feature 1: Config-Driven Dynamic Routing & Reverse Proxy
- Parses `config.yaml` at startup with **fail-fast validation** (malformed YAML, duplicate path prefixes, missing upstream targets, invalid durations/thresholds abort startup loudly with clear errors—no silent fallbacks).
- Uses `httputil.ReverseProxy` with the modern `Rewrite(*httputil.ProxyRequest)` hook instead of legacy `Director`, guaranteeing safe hop-by-hop header stripping and blocking `X-Forwarded-*` spoofing.
- Uses a shared, tuned `http.Transport` (`MaxIdleConns`, `MaxIdleConnsPerHost`, `IdleConnTimeout`, `ResponseHeaderTimeout`) to reuse upstream TCP connections under load and avoid ephemeral port exhaustion.
- Attaches a `sync.Pool`-backed `BufferPool` to `httputil.ReverseProxy` so concurrent streaming copies reuse buffers and minimize GC churn.
- Strips gateway prefixes (e.g., `/api/v1/users/42` → `/users/42`) and injects trusted `X-Tenant-Id` and `X-Request-Id` headers.

### Feature 2: Edge Security & Tenant Authentication
- Stores tenant API keys as **SHA-256 hex digests** in `config.yaml` (plus a small CLI subcommand/flag such as `lintel hash-key` for local developer ergonomics).
- Hashes the incoming `X-API-Key` header and compares digests using `crypto/subtle.ConstantTimeCompare`.
- Never logs `X-API-Key` or `Authorization` headers.
- Enforces configurable `http.MaxBytesReader` request body limits to defend against memory-exhaustion payloads.

### Feature 3: Tiered Token-Bucket Rate Limiter + Memory Eviction
- Enforces independent rate limits per tenant based on plan tier (e.g., `free`: 2 req/s, burst 5; `pro`: 20 req/s, burst 50).
- Runs **after** authentication so unauthenticated/spoofed keys cannot allocate bucket entries.
- Stores `map[string]*clientLimiter` protected by a mutex, wrapping `golang.org/x/time/rate.Limiter` and `lastSeen` timestamp.
- Background cleanup goroutine driven by `time.Ticker` (stopped cleanly via context cancellation on shutdown) evicts limiters idle longer than `idle_ttl` (e.g., 5 minutes).
- Emits accurate `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `Retry-After` headers; aborts with `429 Too Many Requests` when exhausted.

### Feature 4: Per-Upstream State-Machine Circuit Breaker
- Maintains an independent breaker instance per upstream service (`users`, `orders`).
- **Closed:** Requests flow normally; consecutive `5xx` responses or transport/timeout errors increment the failure counter; a successful non-`5xx` response resets it. **Client `4xx` responses never trip the breaker.**
- **Open:** Once consecutive failures reach `failure_threshold` (e.g., 5), the breaker opens for `cooldown` (e.g., 15s) and immediately rejects requests with `503 Service Unavailable`.
- **Half-Open:** After cooldown expires, admits at most `half_open_max_probes` concurrent probe requests (rejecting excess concurrent traffic with `503` to prevent thundering herds). Probe success resets to `Closed`; any probe failure trips immediately back to `Open`.
- Logs every state transition structurally and updates the circuit-breaker Prometheus gauge.

### Feature 5: Concurrent Fan-Out Aggregator (`errgroup`)
- Exposes `GET /api/v1/dashboard/:userId`, acting as a BFF route combining user profile and recent orders into one merged JSON response.
- Uses `errgroup.WithContext` paired with a strict aggregate `context.WithTimeout` (e.g., 2s).
- Routes outbound calls through the **same pooled `http.Transport` and per-upstream circuit breakers** used by the reverse proxy so an `Open` upstream fails immediately instead of being hammered.
- Cancels the shared context immediately on first error or timeout so sibling in-flight HTTP calls abort cleanly.
- Bounds upstream JSON body reads (`io.LimitReader`) so an unexpectedly large upstream response cannot spike gateway memory.

### Feature 6: Production Lifecycle & Observability
- Runs Gin in `gin.ReleaseMode` by default to eliminate debug overhead on the hot path.
- Structured JSON logging (`log/slog`) to `stdout` capturing `request_id`, `tenant_id`, `route`, `upstream`, `status`, and `duration_ms`.
- Lightweight zero-dependency `/metrics` (Prometheus text format) with cardinality awareness (keep `tenant` label configurable so high-tenant deployments can omit it).
- Explicit `http.Server` timeouts (`ReadHeaderTimeout`, `WriteTimeout`, `IdleTimeout`) to defend against slow-client attacks and hung sockets.
- Ordered graceful shutdown via `signal.NotifyContext` (`SIGINT`/`SIGTERM`):
  1. Flip `/readyz` to unready so load balancers stop routing new traffic.
  2. Drain active HTTP/proxy requests via `srv.Shutdown(ctx)` within `shutdown_timeout`.
  3. Cancel background goroutines (rate-limiter TTL eviction ticker).
  4. Close idle upstream connections (`transport.CloseIdleConnections()`).
- Service/daemon-ready out of the box: single static binary (`CGO_ENABLED=0`) that runs seamlessly under systemd, Docker, or Kubernetes (honoring Go's native `GOMEMLIMIT`/`GOMAXPROCS`).

---

## 5. Extensibility Seams (Built In, Zero Overhead)

Core subsystems are decoupled behind small interfaces so future features slot in without rewriting routing or middleware:

| Seam / Interface | MVP Implementation | Future Drop-In Extensions |
| :--- | :--- | :--- |
| `auth.Store` (`Resolve(apiKey) (Tenant, error)`) | Static SHA-256 config map | Hot-reloaded store, JWT/OIDC verifier, external DB/Vault lookup |
| `ratelimit.Limiter` (`Allow(ctx, tenant) (Decision, error)`) | In-memory token bucket + TTL eviction | Distributed Redis + Lua script, sliding window, tenant burst overrides |
| `circuitbreaker.Breaker` (`Allow() (done func(bool), err error)`) | Consecutive-failure state machine | Rolling error-rate window, latency-based tripping |
| `proxy.UpstreamResolver` | Single static target URL per prefix | Multi-instance pool (round-robin / EWMA) + active health checks |
| `aggregator.FailurePolicy` | Strict fail-fast (`errgroup` cancel) | Degraded/partial response mode (mark optional upstreams as degraded) |
| Post-response middleware hook | Access logging & `/metrics` | AI / LLM SSE & JSON token-budget metering, response caching |

---

## 6. Verification & Chaos Simulation Suite

Instead of a throwaway UI, Lintel validates behavior with a **3-tier test and simulation suite** inside the repository:

1. **Unit Tests & Microbenchmarks (`*_test.go`, `go test -race ./...`)**
   - Rate limiter: burst allowance, throttling, refill over time, TTL eviction of stale tenants, clean shutdown with no goroutine leaks.
   - Circuit breaker: exact transitions (`Closed → Open → Half-Open → Closed / Open`), `4xx` non-tripping guarantee, strict concurrent probe cap in `Half-Open`.
   - Benchmarks (`BenchmarkRateLimiter`, `BenchmarkCircuitBreaker`) quantifying ns/op and allocs/op on the hot path.
2. **End-to-End Integration Tests (`net/http/httptest`)**
   - Spins up `httptest.NewServer` fake upstreams alongside the real Gin engine.
   - Verifies header injection (`X-Tenant-Id`, `X-Request-Id`), `X-Forwarded-*` anti-spoofing, body-size cap (`413`), `401`/`429`/`503` paths, `/metrics` increments, and `errgroup` sibling cancellation when an upstream fails or stalls.
3. **Chaos & Load Simulator (`cmd/simulator` + `cmd/mock-upstream`)**
   - `cmd/mock-upstream`: controllable fake `users` and `orders` services with fault flags (e.g., `?delay=500ms`, `/chaos/toggle-orders-down`, configurable 5xx error injection).
   - `cmd/simulator`: concurrent worker goroutines modeling `free` and `pro` tenants, printing live terminal telemetry: total requests, `200`/`429`/`503` counts, `p50`/`p95`/`p99` latencies, and circuit-breaker trip & recovery timing.

---

## 7. Planned Project Layout

Kept intentionally flat and cohesive—no unnecessary package sprawl:

```text
lintel/
├── cmd/
│   ├── lintel/            # Gateway entrypoint, CLI flags (e.g. hash-key), graceful shutdown
│   ├── mock-upstream/     # Controllable mock microservices with chaos/fault endpoints
│   └── simulator/         # Concurrent load & chaos simulator with p50/p95/p99 reporting
├── internal/
│   ├── config/            # YAML schema, validation, fail-fast loader
│   ├── auth/              # Store interface + SHA-256 constant-time tenant resolver
│   ├── ratelimit/         # Limiter interface + token bucket store + TTL eviction
│   ├── circuitbreaker/    # Breaker interface + per-upstream state machine
│   ├── proxy/             # Modern httputil.ReverseProxy (Rewrite) + tuned http.Transport
│   ├── aggregator/        # Concurrent errgroup BFF fan-out handler
│   ├── middleware/        # Request ID, slog logger, recovery, body limit, auth, rate limit
│   ├── observability/     # slog setup, lightweight Prometheus /metrics, /healthz, /readyz
│   └── server/            # Gin server assembly, route wiring, and ordered graceful shutdown
├── configs/
│   └── config.example.yaml
├── Makefile               # run, test, test-race, bench, sim targets
└── CONTEXT.md             # This living architecture & context document
```

> **Incremental Layout Note:** During Milestones 1–3, `main.go` and `config.example.yaml` live at the repository root to avoid premature folder sprawl; `cmd/` and `configs/` are introduced in Milestone 4 alongside `mock-upstream` and `simulator`.

---

## 8. Draft Configuration Schema (`configs/config.example.yaml`)

```yaml
server:
  addr: ":8080"
  read_header_timeout: 5s
  write_timeout: 15s
  idle_timeout: 60s
  shutdown_timeout: 10s
  max_body_bytes: 1048576 # 1 MiB

tiers:
  free:
    rate_per_sec: 2
    burst: 5
  pro:
    rate_per_sec: 20
    burst: 50

rate_limiter:
  eviction_interval: 1m
  idle_ttl: 5m

tenants:
  - id: "tenant-alpha"
    tier: "free"
    api_key_sha256: "<sha256-hex>"
  - id: "tenant-beta"
    tier: "pro"
    api_key_sha256: "<sha256-hex>"

upstreams:
  users:
    prefix: "/api/v1/users"
    strip_prefix: "/api/v1"
    target: "http://localhost:9001"
    response_header_timeout: 3s
    circuit_breaker:
      failure_threshold: 5
      cooldown: 15s
      half_open_max_probes: 2
  orders:
    prefix: "/api/v1/orders"
    strip_prefix: "/api/v1"
    target: "http://localhost:9002"
    response_header_timeout: 3s
    circuit_breaker:
      failure_threshold: 5
      cooldown: 15s
      half_open_max_probes: 2

aggregator:
  dashboard_timeout: 2s
```

---

## 9. Build Milestones & Future Extension Backlog

### Core Build Milestones (Zero External Infra)
- [x] **Milestone 1 — Core Foundation:** `go.mod`, config loader + fail-fast validation, `slog` + `X-Request-Id` + body-limit middleware, `/healthz` & `/readyz`, modern `ReverseProxy` (`Rewrite`) with tuned `http.Transport`, graceful shutdown.
- [ ] **Milestone 2 — Edge Auth & Tiered Rate Limiting:** `auth.Store` (SHA-256 + `crypto/subtle` + `hash-key` helper), `ratelimit.Limiter` interface, per-tenant token bucket + TTL eviction, quota headers, unit + `-race` + benchmark tests.
- [ ] **Milestone 3 — Resilience & Fan-Out:** `circuitbreaker.Breaker` per upstream (`Closed`/`Open`/`Half-Open` with bounded probes), `errgroup` BFF aggregator (`/api/v1/dashboard/:userId`) sharing breakers & transport, `httptest` E2E integration suite.
- [ ] **Milestone 4 — Observability, Chaos Proof & Polish:** Zero-dependency Prometheus `/metrics`, `cmd/mock-upstream` + `cmd/simulator` with live `p50`/`p95`/`p99` & fault injection, `Makefile`, and public GitHub `README.md`.

### Future Extension Backlog (Opt-In, Plugs Into Existing Interfaces)
> **Scope Boundary:** Items in Sections 1–8 and the Core Build Milestones above are adopted for MVP implementation. Everything below is explicitly deferred for future iterations—only built when benchmarks or deployment needs justify it.

- **High-Concurrency In-Memory Limiter Tuning:** Sharded rate-limiter map (e.g., 16–32 shards) to reduce mutex contention + hard max-entries cap alongside TTL eviction (benchmark-triggered upgrade before needing Redis).
- **Dedicated Internal/Admin Listener:** Serve `/healthz`, `/readyz`, and `/metrics` on a separate private/localhost port rather than sharing the public ingress listener.
- **Hot Config Reload (`SIGHUP` + `atomic.Pointer`):** Zero-downtime reload of tenants, tiers, and routes without restarting the binary or adding infra.
- **Degraded BFF Responses:** Optional partial-response policy on `/api/v1/dashboard/:userId` (e.g., return user profile + `"degraded": ["orders"]` if `orders` circuit is open).
- **Pre-Auth IP Guard:** Lightweight per-IP rate limiter ahead of auth to protect against brute-force API-key spraying.
- **Multi-Target Upstream Pool:** Round-robin or least-latency load balancing across multiple upstream instances per route with passive/active health checks.
- **Distributed Rate Limiter (Redis + Lua):** Opt-in `ratelimit.Limiter` adapter for multi-instance horizontal scaling.
- **OpenTelemetry Tracing:** W3C `traceparent` propagation & spans once multi-service tracing is needed.
- **AI / LLM Gateway Mode:** Post-response body/SSE parser middleware that meters prompt + completion tokens against per-tenant token budgets.
