# Lintel

> **A load-bearing, multi-tenant API Gateway, Reverse Proxy, and Resilience Layer in Go (Gin).**

In architecture, a **lintel** is the horizontal structural beam spanning an opening—bearing the weight from above so the passage underneath never collapses. **Lintel** serves that same role at the edge of your backend: authenticating API consumers, enforcing per-tenant rate limits, isolating degraded upstream services, and aggregating microservice calls under strict latency and memory budgets.

> **Status:** Project Bootstrap (Pre-Milestone 1). The Go module, dependencies, and starter files are initialized; core gateway implementation starts in Milestone 1. See [CONTEXT.md](CONTEXT.md) for the full architectural blueprint.

---

## Core Philosophy

Lintel is designed as a **self-hosted, single-binary** edge gateway with zero mandatory external infrastructure:

- **Bounded Everything:** Explicit ceilings on upstream connection pools (`http.Transport`), server/upstream timeouts, request body sizes (`http.MaxBytesReader`), concurrent half-open circuit probes, and TTL-evicted rate-limiter state.
- **Fail Fast, Isolate Blast Radius:** Invalid auth is rejected (`401`) before allocating limiter state, noisy tenants are shed (`429`) without starving others, and failing upstreams are short-circuited per service (`503`).
- **Zero-Trust at the Edge:** Uses `httputil.ReverseProxy.Rewrite` to strip hop-by-hop headers and prevent `X-Forwarded-*` spoofing, checks SHA-256 API keys in constant time (`crypto/subtle`), never logs credentials, and injects verified `X-Tenant-Id` and `X-Request-Id` headers downstream.
- **Single-Binary, Low Overhead:** Compiles with `CGO_ENABLED=0` and runs from a single `config.yaml`—no Redis, databases, or sidecar dependencies required.
- **Interface-Driven Extensibility:** Auth, rate limiting, circuit breaking, and aggregation sit behind narrow Go interfaces so distributed backends (e.g., Redis) or custom policies plug in without handler rewrites.
- **Chaos-Verified:** Built to be proven with `go test -race`, hot-path microbenchmarks, `httptest` E2E tests, and a built-in load & fault-injection simulator.

---

## Request Pipeline Architecture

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

Operational endpoints (exempt from tenant auth and rate limiting): `GET /healthz`, `GET /readyz`, and `GET /metrics`.

---

## Planned Core Features & Verification

- **Config-Driven Reverse Proxy:** YAML routing with fail-fast startup validation, `httputil.ReverseProxy` (`Rewrite`), tuned `http.Transport`, and `sync.Pool` buffer reuse.
- **Edge Security & Tiered Rate Limiting:** SHA-256 constant-time tenant key auth, `free`/`pro` token buckets (`golang.org/x/time/rate`) with background TTL eviction, and `X-RateLimit-*` / `Retry-After` headers.
- **Per-Upstream Circuit Breaker:** Independent `Closed` / `Open` / `Half-Open` state machines with bounded probe concurrency and `4xx` non-tripping semantics.
- **Concurrent BFF Aggregator:** `GET /api/v1/dashboard/:userId` fanning out via `errgroup` with strict deadline cancellation and shared circuit breakers.
- **3-Tier Verification Strategy:**
  1. Unit tests (`go test -race ./...`) & hot-path microbenchmarks.
  2. `httptest` end-to-end integration tests over the real Gin router.
  3. Built-in chaos & load simulator (`mock-upstream` + `simulator`) reporting `200`/`429`/`503` counts, `p50`/`p95`/`p99` latencies, and circuit-breaker trip/recovery timing.

---

## Lean Dependencies

Lintel keeps external packages strictly minimal, leaning on the Go standard library (`net/http/httputil`, `log/slog`, `sync`, `crypto/subtle`, `os/signal`) for the core engine:

- [`github.com/gin-gonic/gin`](https://github.com/gin-gonic/gin) — HTTP routing & middleware chain
- [`golang.org/x/time/rate`](https://pkg.go.dev/golang.org/x/time/rate) — Token-bucket rate limiting
- [`golang.org/x/sync/errgroup`](https://pkg.go.dev/golang.org/x/sync/errgroup) — Concurrent fan-out with fail-fast cancellation
- [`gopkg.in/yaml.v3`](https://gopkg.in/yaml.v3) — Configuration parsing

---

## Quick Start (Current Bootstrap)

Copy the draft configuration and verify the starter build and tests:

```bash
cp config.example.yaml config.yaml
make build
make vet
make test-race
```

> Note: `main.go` is currently a minimal placeholder prior to Milestone 1 implementation.

---

## Roadmap

- [ ] **Milestone 1 — Core Foundation:** Config loader + fail-fast validation, `slog` + `X-Request-Id` + body-limit middleware, `/healthz` & `/readyz`, modern `ReverseProxy` (`Rewrite`) with tuned `http.Transport`, graceful shutdown.
- [ ] **Milestone 2 — Edge Auth & Tiered Rate Limiting:** `auth.Store` (SHA-256 + `crypto/subtle` + `hash-key` helper), `ratelimit.Limiter` interface, per-tenant token bucket + TTL eviction, quota headers, unit + `-race` + benchmark tests.
- [ ] **Milestone 3 — Resilience & Fan-Out:** `circuitbreaker.Breaker` per upstream (`Closed`/`Open`/`Half-Open` with bounded probes), `errgroup` BFF aggregator (`/api/v1/dashboard/:userId`) sharing breakers & transport, `httptest` E2E integration suite.
- [ ] **Milestone 4 — Observability, Chaos Proof & Polish:** Zero-dependency Prometheus `/metrics`, mock upstream + chaos load simulator with live `p50`/`p95`/`p99` reporting, and updated documentation.

For detailed design notes, configuration schema, and future extension seams, see [CONTEXT.md](CONTEXT.md).

