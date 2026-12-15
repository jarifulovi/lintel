# Lintel

> **A load-bearing, multi-tenant API Gateway, Reverse Proxy, and Resilience Layer in Go (Gin).**

In architecture, a **lintel** is the horizontal structural beam spanning an opening—bearing the weight from above so the passage underneath never collapses. **Lintel** serves that same role at the edge of your backend: authenticating API consumers in constant time, enforcing tiered per-tenant rate limits, isolating failing upstreams per service, and aggregating microservice calls under strict latency and memory budgets—all in a single static binary with zero external infrastructure.

**Status:** MVP Complete — Milestones 1 through 4 implemented and verified (`go vet`, `go test -race`, microbenchmarks, `httptest` E2E suite, and live fault-injection chaos simulation). See [CONTEXT.md](CONTEXT.md) for architectural notes and future extension seams.

---

## Core Philosophy

- **Bounded Everything:** Explicit ceilings on upstream TCP connection pools (`http.Transport`), server and upstream timeouts, request body limits (`ContentLength` fast-reject + `http.MaxBytesReader`), outbound BFF response reads (`io.LimitReader`), half-open circuit probes, and TTL-evicted rate-limiter state.
- **Fail Fast, Isolate Blast Radius:** Invalid keys fail with `401` before touching rate-limiter memory; noisy tenants shed excess traffic with `429` without affecting neighbors; an unhealthy upstream trips only its own circuit breaker (`503`)—never cascading into healthy services.
- **Zero-Trust at the Edge:** Uses `httputil.ReverseProxy.Rewrite` to strip hop-by-hop headers and block `X-Forwarded-*` spoofing, compares SHA-256 key digests with `crypto/subtle.ConstantTimeCompare`, never logs credentials, and injects verified `X-Tenant-Id` and `X-Request-Id` headers downstream.
- **Single-Binary, Low Overhead:** Compiles statically with `CGO_ENABLED=0` and runs from one YAML config—no Redis, databases, or telemetry sidecars required.
- **Interface-Driven Extensibility:** Auth (`auth.Store`), rate limiting (`ratelimit.Limiter`), circuit breaking (`circuitbreaker.Breaker`), upstream resolution (`proxy.UpstreamResolver`), and fan-out policy (`aggregator.FailurePolicy`) sit behind narrow Go interfaces.
- **Chaos-Verified:** Proven with `go test -race ./...`, zero/low-allocation hot-path microbenchmarks, in-process `httptest` integration tests, and a built-in concurrent load & fault-injection simulator.

---

## Request Pipeline Architecture

```text
Client Request
      │
      ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ 1. Operational Endpoints (Outside Tenant Auth / Rate Limiting)          │
│    • GET /healthz   (liveness)                                          │
│    • GET /readyz    (readiness; flips unready on SIGINT/SIGTERM)        │
│    • GET /metrics   (Prometheus text 0.0.4 exposition)                  │
├─────────────────────────────────────────────────────────────────────────┤
│ 2. Ingress, Safety & Observability Middleware                           │
│    • Panic recovery & request body cap (ContentLength + MaxBytesReader) │
│    • Validates / generates & propagates X-Request-Id                    │
│    • Structured JSON logs (log/slog) & Prometheus /metrics recording    │
├─────────────────────────────────────────────────────────────────────────┤
│ 3. Auth & Tenant Resolution Middleware                                  │
│    • Hashes X-API-Key (SHA-256) & matches in constant time              │
│    • Resolves tenant_id & plan tier (free | pro) into request context   │
│    • Rejects missing/invalid keys with 401 before limiter allocation    │
├─────────────────────────────────────────────────────────────────────────┤
│ 4. Per-Tenant Tiered Rate Limiter Middleware                            │
│    • Token-bucket lookup per tenant_id (golang.org/x/time/rate)         │
│    • Background TTL eviction prevents unbounded memory growth           │
│    • Emits X-RateLimit-Limit, X-RateLimit-Remaining, Retry-After        │
│    • Sheds excess load immediately with 429 Too Many Requests           │
├─────────────────────────────────────────────────────────────────────────┤
│ 5. Routing & Execution Layer                                            │
│                                                                         │
│    ├──► Standard Reverse Proxy  (/api/v1/users/*, /api/v1/orders/*)     │
│    │     • Checks per-upstream Circuit Breaker (Closed/Open/Half-Open)  │
│    │     • Rewrites path & sets X-Forwarded-*, X-Tenant-Id, X-Request-Id│
│    │     • Forwards via tuned http.Transport + sync.Pool buffer pool    │
│    │     • Trips on 5xx / transport timeouts (never on 4xx/413/cancel)  │
│    │                                                                    │
│    └──► Concurrent BFF Fan-Out Aggregator  (/api/v1/dashboard/:userId)  │
│          • Fans out to Users + Orders concurrently via errgroup         │
│          • Enforces strict aggregate context.WithTimeout                │
│          • Shares the same per-upstream circuit breakers & transport    │
│          • Cancels in-flight sibling calls immediately on error/timeout │
└─────────────────────────────────────────────────────────────────────────┘
```

> **Production Note:** Restrict `/metrics` (and optionally `/healthz` / `/readyz`) at your firewall, ingress controller, or load balancer so Prometheus endpoints are not publicly exposed on internet-facing ingress.

---

## Repository Layout

```text
lintel/
├── cmd/
│   ├── lintel/                # Gateway binary CLI (-config, hash-key, SIGINT/SIGTERM drain)
│   ├── mock-upstream/         # Controllable fake users (:9001) & orders (:9002) with chaos hooks
│   └── simulator/             # Concurrent traffic & fault-injection tool (-mode sim|chaos|load)
├── internal/
│   ├── config/                # Strict YAML schema loader (KnownFields) & fail-fast validation
│   ├── auth/                  # Store interface, SHA-256 constant-time tenant resolver
│   ├── ratelimit/             # Limiter interface, token-bucket MemoryStore, TTL eviction
│   ├── circuitbreaker/        # Breaker interface & generation-guarded Closed/Open/Half-Open SM
│   ├── proxy/                 # ReverseProxy (Rewrite), Transport pool, BufferPool, BreakerTransport
│   ├── aggregator/            # FailurePolicy interface & errgroup /api/v1/dashboard/:userId BFF
│   ├── middleware/            # RequestID, Recovery, AccessLogger, Metrics, BodyLimit, Auth, RateLimit
│   ├── observability/         # slog JSON setup, /healthz, /readyz, zero-dep Prometheus /metrics
│   └── server/                # Gin assembly, route wiring, ordered 4-step graceful shutdown
├── configs/
│   └── config.example.yaml    # Annotated starter configuration with dev keys
├── Makefile                   # build, run, mock, sim, sim-chaos, sim-load, test, test-race, bench, vet
└── CONTEXT.md                 # Architecture blueprint & future extension seams
```

---

## Quick Start

### Prerequisites

- **Go** `1.27+` (module targets `go 1.27.4`)
- `make` and `curl`

### 1. Configure & Build

Copy the example config (preloaded with local dev keys `dev-free-key` and `dev-pro-key`) and build all three static binaries (`CGO_ENABLED=0`):

```bash
cp configs/config.example.yaml config.yaml
make build
```

To hash your own tenant API key before adding it to `config.yaml`:

```bash
./lintel hash-key "my-secret-api-key"
```

### 2. Run Locally (Gateway + Mock Upstreams + Simulator)

Open three terminals:

```bash
# Terminal 1: controllable mock users (:9001) and orders (:9002) services
./mock-upstream

# Terminal 2: Lintel API gateway (:8080)
./lintel -config config.yaml

# Terminal 3: run steady simulation, chaos outage/recovery, or throughput load
./simulator -mode sim
./simulator -mode chaos -duration 25s
./simulator -mode load -workers 32
```

Or use the equivalent `Makefile` targets (`make mock`, `make run`, `make sim`, `make sim-chaos`, `make sim-load`).

### 3. Sample `curl` Requests

```bash
# Probes & Prometheus metrics
curl -s http://localhost:8080/healthz
curl -s http://localhost:8080/readyz
curl -s http://localhost:8080/metrics | head -n 25

# Reverse-proxied upstream request (200 OK)
curl -i -H "X-API-Key: dev-free-key" http://localhost:8080/api/v1/users/42

# Concurrent BFF dashboard fan-out (Users + Orders merged)
curl -s -H "X-API-Key: dev-pro-key" http://localhost:8080/api/v1/dashboard/42

# Unauthenticated request (401 Unauthorized)
curl -i http://localhost:8080/api/v1/users/42

# Exceed free tier burst (5) to observe 429 + X-RateLimit-* + Retry-After headers
for i in $(seq 1 7); do
  curl -s -o /dev/null -w "req $i -> %{http_code}\n" \
    -H "X-API-Key: dev-free-key" http://localhost:8080/api/v1/users/42
done
```

---

## Verification & Observed Results

Run static analysis, full unit + `httptest` E2E tests under the Go race detector, and hot-path benchmarks:

```bash
make vet
make test-race
make bench
```

### Hot-Path Microbenchmarks

Observed via `make bench` on `linux/amd64` (`Intel(R) Core(TM) i7-8665U CPU @ 1.90GHz`):

| Benchmark | Iterations | Latency (`ns/op`) | Memory (`B/op`) | Allocations (`allocs/op`) |
| :--- | ---: | ---: | ---: | ---: |
| `BenchmarkRateLimiter_SingleTenant-8` | 8,013,946 | `169.5 ns/op` | `0 B/op` | `0 allocs/op` |
| `BenchmarkRateLimiter_ParallelMultiTenant-8` | 16,510,606 | `68.87 ns/op` | `0 B/op` | `0 allocs/op` |
| `BenchmarkCircuitBreaker_Closed-8` | 16,091,786 | `78.70 ns/op` | `48 B/op` | `2 allocs/op` |
| `BenchmarkCircuitBreaker_ParallelClosed-8` | 7,608,499 | `162.7 ns/op` | `48 B/op` | `2 allocs/op` |
| `BenchmarkMetrics_RecordHTTPRequest-8` | 16,305,631 | `74.22 ns/op` | `0 B/op` | `0 allocs/op` |
| `BenchmarkMetrics_ParallelRecordHTTPRequest-8` | 9,706,209 | `129.6 ns/op` | `0 B/op` | `0 allocs/op` |

### Observed Memory Footprint

Measured via `/proc/<pid>/status` (`VmRSS` / `VmHWM`) during 5s, 32-worker `./simulator -mode load` runs on `linux/amd64` (8 threads, stdout discarded):

- **Idle:** ~`11.2 MB` RSS
- **Peak under load:** ~`20.3 MB` (`429` shedding) / ~`21.3 MB` (`200` proxy + BFF fan-out), staying flat across subsequent runs
- Actual RSS varies slightly with `GOMAXPROCS`, `GOGC`, active tenant count, and in-flight buffers; set `GOMEMLIMIT` to enforce a hard ceiling in constrained containers.

### Live Chaos Simulation & `/metrics` Proof

Observed from a live run of `./mock-upstream` + `./lintel` + `./simulator -mode chaos -duration 10s -workers 6` (with `failure_threshold: 3`, `cooldown: 2s`, `half_open_max_probes: 1`):

```text
[ 1.0s] total=366 200=75 429=261 503=0 p99=2.561ms
[ 2.0s] total=738 200=97 429=575 503=0 p99=2.416ms
[chaos] orders upstream toggled DOWN (500s injected)
[ 3.0s] total=1098 200=105 429=877 503=12 p99=2.774ms
[ 4.0s] total=1452 200=109 429=1178 503=29 p99=2.731ms
[ 5.0s] total=1812 200=112 429=1476 503=48 p99=2.603ms
[chaos] orders upstream restored UP (awaiting cooldown recovery)
[ 6.0s] total=2166 200=121 429=1777 503=60 p99=2.601ms
[ 7.0s] total=2520 200=141 429=2073 503=62 p99=2.581ms
[ 8.0s] total=2880 200=164 429=2383 503=62 p99=2.561ms
[ 9.0s] total=3239 200=185 429=2688 503=62 p99=2.512ms

=== Lintel Simulator Summary ===
Mode:             chaos
Workers:          6
Elapsed:          10s
Total Requests:   3594 (359.4 req/s)

Status Breakdown:
  200 OK:         207
  401 Unauth:     186
  413 Too Large:  150
  429 RateLimit:  2985
  500 Upstream:   2
  502 BadGW:      2
  503 Breaker:    62
  504 Timeout:    0
  Other HTTP:     0
  Transport Err:  0

Latency Percentiles:
  p50:            1.078ms
  p95:            1.895ms
  p99:            2.52ms

Chaos & Circuit Breaker Timing:
  Trip (first 503):      149ms after orders outage
  Recovery (first 200):  757ms after orders restore
```

Corresponding `/metrics` snapshot after recovery (note `orders` recovered to `0` Closed while `users` recorded zero breaker trips):

```prometheus
lintel_http_requests_total{method="POST",route="/api/v1/orders",status="413",tenant="anonymous"} 150
lintel_rate_limit_rejected_total{tier="free",tenant="tenant-alpha"} 1062
lintel_rate_limit_rejected_total{tier="pro",tenant="tenant-beta"} 1923
lintel_circuit_breaker_state{upstream="orders"} 0
lintel_circuit_breaker_state{upstream="users"} 0
lintel_circuit_breaker_transitions_total{upstream="orders",from="closed",to="open"} 1
lintel_circuit_breaker_transitions_total{upstream="orders",from="half-open",to="closed"} 1
lintel_circuit_breaker_transitions_total{upstream="orders",from="half-open",to="open"} 1
lintel_circuit_breaker_transitions_total{upstream="orders",from="open",to="half-open"} 2
```

---

## Lean Dependencies

Lintel keeps external packages strictly minimal (`go.mod` has 4 direct dependencies) and relies on the Go standard library for reverse proxying, JSON structured logging, cryptography, signals, metrics, and testing:

- [`github.com/gin-gonic/gin`](https://github.com/gin-gonic/gin) — HTTP routing & middleware pipeline
- [`golang.org/x/time/rate`](https://pkg.go.dev/golang.org/x/time/rate) — Token-bucket rate limiting
- [`golang.org/x/sync/errgroup`](https://pkg.go.dev/golang.org/x/sync/errgroup) — Concurrent BFF fan-out with fail-fast cancellation
- [`gopkg.in/yaml.v3`](https://gopkg.in/yaml.v3) — Strict YAML configuration decoding

---

## Completed Milestones

- [x] **Milestone 1 — Core Foundation:** Config loader with strict validation, `slog` JSON logging, `X-Request-Id`, panic recovery, body-limit middleware, `/healthz` & `/readyz`, `ReverseProxy` (`Rewrite`) with pooled `http.Transport` & `sync.Pool` buffers, graceful shutdown.
- [x] **Milestone 2 — Edge Auth & Tiered Rate Limiting:** `auth.Store` (SHA-256 + `crypto/subtle` + `lintel hash-key`), `ratelimit.Limiter` interface, per-tenant token bucket + background TTL eviction, `X-RateLimit-*` / `Retry-After` headers.
- [x] **Milestone 3 — Resilience & Fan-Out:** Per-upstream `circuitbreaker.Breaker` (`Closed` / `Open` / `Half-Open` with bounded probes), `errgroup` BFF aggregator (`/api/v1/dashboard/:userId`) sharing breakers and transport, full `httptest` E2E integration suite.
- [x] **Milestone 4 — Observability, Chaos Proof & Polish:** Zero-dependency Prometheus `/metrics`, `cmd/mock-upstream` + `cmd/simulator` (`sim`/`chaos`/`load`), updated `Makefile`, and final documentation.

For extension seams and deferred post-MVP enhancements, see [CONTEXT.md](CONTEXT.md).
