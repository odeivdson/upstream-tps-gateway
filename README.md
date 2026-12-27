# upstream-tps-gateway

![Status](https://img.shields.io/badge/Status-Production--Hardened-brightgreen)
[![CI](https://github.com/odeivdson/upstream-tps-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/odeivdson/upstream-tps-gateway/actions/workflows/ci.yml)
![.NET](https://img.shields.io/badge/.NET-10.0-512BD4)
![Coverage](https://img.shields.io/badge/Coverage-%E2%89%A590%25-brightgreen)
![TypeScript](https://img.shields.io/badge/TypeScript-NestJS%2010-E0234E)
![Redis](https://img.shields.io/badge/Redis-7%20Lua%20Cluster--Safe-DC382D)
![MongoDB](https://img.shields.io/badge/MongoDB-7%20Dynamic%20Config-47A248)
![Keycloak](https://img.shields.io/badge/Auth-Keycloak%2025%20JWKS-4D4D4D)

A production-hardened **TPS Control, Dynamic Prioritization & Multi-Upstream Gateway** built with **.NET 10 (Hexagonal Architecture + YARP `IHttpForwarder`)**, **Redis 7 Lua**, **MongoDB 7**, **Keycloak 25 JWKS**, **OpenTelemetry (Prometheus + W3C/OTLP)**, and **NestJS 10** simulators.

Enforces strict upstream TPS ceilings (e.g., **25 TPS**) across prioritized service lanes with **up to 100% idle capacity borrowing**, **FIFO tie-breaking**, **active-priority headroom reservation**, **per-client fair-share sub-quotas**, **bounded priority wait queues**, **lock-free circuit breaking**, **cluster-wide AIMD**, and **fail-closed RBAC control-plane APIs**.

---

## Problem & Key Capabilities

When external upstream providers enforce strict global ceilings (e.g., **25 TPS**) and reject bursts with `HTTP 429 Too Many Requests`, uncoordinated callers starve critical traffic or waste idle capacity.

- **Atomic Redis Lua Sliding Window (Cluster-Safe):** Executes `EVALSHA` with Redis Cluster `{upstreamId}` hash tags (`gw:{upstreamId}:*`), granting guaranteed `baseTps`, lending up to **100% idle capacity** by priority + FIFO, reserving `headroomTps` when higher-priority lanes signal demand, and enforcing optional per-client fair-share (`maxTpsPerClient`).
- **Multi-Upstream & Priority Isolation:** Supports multiple named `upstreams[]` with independent TPS ceilings, outbound auth (`noop` / `apikey` / `oauth2` / `mtls`), `5xx` circuit breakers (`UpstreamCircuitBreakerRegistry`), and priority-separated socket bulkheads (`PriorityBulkheadInvoker`).
- **Zero-Downtime Dynamic Config:** Polls MongoDB (`active_config`) and subscribes to Redis Pub/Sub (`gw:config:invalidate`) for instant reloads via `Interlocked.Exchange`. Protected by an RBAC **Control-Plane API** (`/_internal/config`) with dry-run validation, optimistic concurrency (CAS), audit history (`gateway_config_history`), and 1-click rollback.
- **Lock-Free Resilience:** Short Redis timeouts (`15–30 ms`), fenced `HalfOpen` probe tokens (`LockFreeCircuitBreaker`), zero-alloc `FastCircularWindowLimiter` fallback with composite slot rollback, bounded `PriorityWaitQueue`, and cluster-coordinated `RedisClusterAimdController`.
- **Strict Security Boundaries:** Local async Keycloak JWT validation (`InboundJwtAuthValidator` with single-flight JWKS refresh, bounded unknown-`kid` cooldown, `RS256` pinning, and `SHA-256` token cache), SSRF protection (`UpstreamIpGuard` unwrapping IPv4-mapped IPv6 + blocking RFC 1918/CGNAT/IMDS/ULA), header sanitization, isolated `EnforcementMode.Shadow`, and dedicated management port (`MANAGEMENT_PORT=9090`).
- **SRE Observability:** Zero-alloc `System.Diagnostics.Metrics` with explicit sub-5ms histogram buckets, W3C/OTLP tracing, Prometheus scrape/alert rules, Grafana dashboard, and chiseled non-root runtime image with built-in `--healthcheck`.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["app-client (NestJS)"] -->|"1. POST /token (client_credentials)"| KC["Keycloak 25 (JWKS)"]
    Client -->|"2. HTTP + Bearer JWT (:8080)"| GW["Gateway (.NET 10 + YARP IHttpForwarder)"]
    GW -.->|"JWKS Cache (single-flight)"| KC
    GW -->|"3. EVALSHA (gw:{upstreamId}:*)"| RD["Redis 7 (Auth + Lua + Pub/Sub)"]
    GW -.->|"4. Snapshot Poll + Pub/Sub"| MG["MongoDB 7 (Auth + History)"]
    GW -.->|"5. Heartbeat + Status + AIMD"| RD
    GW -->|"6. Raw Stream Proxy (<= 25 TPS)"| UP["fornecedor (NestJS - Strict 25 TPS)"]
    Ops["SRE / PM / Prometheus"] -->|"/_internal/* & /metrics (:9090)"| GW
```

---

## Repository Structure

```text
├── .ai/context.yaml           # Machine-readable repository context & gates
├── .editorconfig              # Shared formatting & UTF-8 rules
├── .env.example               # Complete environment variable reference
├── .github/workflows/ci.yml   # SHA-pinned CI (build, unit, Testcontainers, >=90% coverage, vuln scan)
├── AGENTS.md                  # Architecture invariants & verified commands
├── deploy/
│   ├── grafana/               # Ready-to-import Grafana overview dashboard
│   └── prometheus/            # Scrape config & alert rules
├── docs/
│   ├── architecture.md        # Hexagonal layers, hot path, and resilience design
│   ├── contracts-and-schemas.md # MongoDB schemas, Redis hash-tag keys, metrics & control-plane API
│   ├── runbook.md             # Authenticated ops, incident simulation, and HTTP diagnostics
│   └── adr/                   # Architecture Decision Records (ADR-001 to ADR-004)
├── scripts/check-coverage.py  # Combined Cobertura line-coverage gate (>= 90%)
├── seed/
│   ├── keycloak-realm.json    # Realm template (${env.*} rendered at startup)
│   └── mongo-init.js          # Versioned active_config seed + app user setup
├── src/
│   ├── gateway/               # .NET 10 solution (Gateway.slnx), Hexagonal layers, Unit & Integration tests
│   ├── fornecedor/            # NestJS 10 upstream provider simulator (strict 25 TPS window)
│   └── app-client/            # NestJS 10 concurrent client load simulator
├── tests/e2e/                 # xUnit + NBomber E2E suite (7 scenarios)
├── docker-compose.yml         # Hardened local stack (auth, internal network, port 9090)
├── docker-compose.e2e.yml     # Localhost port overlay for E2E tests
└── Makefile                   # Shortcuts (env, up, up-e2e, down, build, test-*, chaos-*)
```

---

## Quick Start

Create a local `.env` from `.env.example` first (never commit `.env`). See [.env.example](.env.example) for the complete list of configuration and security variables.

### macOS / Linux (`Makefile`)

```bash
cp .env.example .env
make up                # Start hardened stack (Gateway :8080, Management :9090)
make test-unit         # Run unit tests (112 tests)
make test-integration  # Run Testcontainers suite (Redis + MongoDB)

# Run full E2E suite (exposes 127.0.0.1 ports for Redis/Mongo/Fornecedor)
make up-e2e
make test-e2e

make down              # Tear down containers & volumes
```

### Windows (PowerShell)

```powershell
Copy-Item .env.example .env
docker compose up --build -d

dotnet build src/gateway/Gateway.slnx --configuration Release
dotnet test src/gateway/Gateway.UnitTests/Gateway.UnitTests.csproj --configuration Release --no-build
dotnet test src/gateway/Gateway.IntegrationTests/Gateway.IntegrationTests.csproj --configuration Release --no-build

# Full E2E suite (xUnit + NBomber with 15s charts & throughput reporting)
docker compose -f docker-compose.yml -f docker-compose.e2e.yml up --build -d
dotnet test tests/e2e/Gateway.E2E.Tests/Gateway.E2E.Tests.csproj

docker compose down -v
```

### Service Health Checklist

| Service | Verification Endpoint / Command | Expected Result |
| :--- | :--- | :--- |
| **Keycloak** | `GET http://localhost:8080/realms/gateway-realm/.well-known/openid-configuration` | `200 OK` with `jwks_uri` |
| **Redis** | `docker exec -e REDISCLI_AUTH="<REDIS_PASSWORD>" gw-redis redis-cli ping` | `PONG` |
| **MongoDB** | `docker exec gw-mongodb mongosh --quiet -u "<MONGO_ROOT_USER>" -p "<MONGO_ROOT_PASSWORD>" --authenticationDatabase admin --eval "db.getSiblingDB('gateway_db').gateway_configs.findOne({_id:'active_config'}).configVersion"` | `1` |
| **Fornecedor** | `GET http://localhost:3001/health` *(with `docker-compose.e2e.yml`)* | `200 OK` (`maxTps: 25`) |
| **Gateway (Live)** | `GET http://localhost:5000/health/live` | `200 OK` |
| **Gateway (Ready)** | `GET http://localhost:5000/health/ready` | `200 OK` (after MongoDB + JWKS load) |
| **Metrics** | `GET http://localhost:9090/metrics` *(isolated on `MANAGEMENT_PORT`)* | Prometheus metrics (`gw_*`) |
| **Diagnostics** | `GET http://localhost:9090/_internal/status` *(requires `svc-readonly-ops` JWT)* | Active version, CB & AIMD state |

> **Production Note:** Keep `UPSTREAM_REQUIRE_HTTPS=true`, `UPSTREAM_BLOCK_INTERNAL_IPS=true`, and `KEYCLOAK_REQUIRE_HTTPS=true` in production. `.env.example` and `docker-compose.e2e.yml` default them to `false` strictly so local Docker bridge communication with `http://fornecedor:3001` works out of the box.

---

## Quality Gates & Verification

| Gate | Command / Standard |
| :--- | :--- |
| **Combined Line Coverage** | `>= 90%` (`python3 scripts/check-coverage.py 90 "coverage/**/coverage.cobertura.xml"`) |
| **Vulnerability Scan** | `0` vulnerable .NET packages (`dotnet list src/gateway/Gateway.slnx package --vulnerable --include-transitive`) |
| **Test Suites** | Unit (`Gateway.UnitTests`), Integration (`Gateway.IntegrationTests` via Testcontainers), E2E (`Gateway.E2E.Tests` via xUnit + NBomber) |
| **CI Hardening** | GitHub Actions pinned by commit SHA, `permissions: contents: read`, `persist-credentials: false`, `npm ci --ignore-scripts` |

---

## Documentation

- [AGENTS.md](AGENTS.md) — Architectural invariants & verified commands (single source of truth)
- [docs/architecture.md](docs/architecture.md) — Hexagonal architecture, hot path, multi-upstream, and resilience flow
- [docs/contracts-and-schemas.md](docs/contracts-and-schemas.md) — MongoDB schemas, Redis Cluster hash-tag keys, metrics catalog, and `/_internal/config` API
- [docs/runbook.md](docs/runbook.md) — Control-plane operations, chaos simulation, and HTTP status diagnostics
- ADRs: [ADR-001](docs/adr/ADR-001-runtime-controllers-raw-proxy.md) · [ADR-002](docs/adr/ADR-002-redis-lua-sliding-window-borrow.md) · [ADR-003](docs/adr/ADR-003-lockfree-cb-and-circular-fallback.md) · [ADR-004](docs/adr/ADR-004-keycloak-singleflight-jwks-cache.md)

---

## Implemented Roadmap

- [x] Hexagonal `.NET 10` gateway (`Domain`, `Application`, `Infrastructure`, `Api`) with zero-alloc `RouteMatcher` & `SnapshotValidator`
- [x] Cluster-safe Redis Lua sliding window (`gw:{upstreamId}:*`) with 100% borrow, FIFO tie-breaking, `headroomTps`, and per-client fair-share (`maxTpsPerClient`)
- [x] Fenced `LockFreeCircuitBreaker`, `FastCircularWindowLimiter` (with slot rollback), `PriorityWaitQueue`, `PriorityBulkheadInvoker`, and `RedisClusterAimdController`
- [x] Multi-upstream routing with pluggable outbound auth (`noop` / `apikey` / `oauth2` / `mtls`), `UpstreamCircuitBreakerRegistry`, and SSRF guard (`UpstreamIpGuard`)
- [x] RBAC Control-Plane API (`/_internal/config`) with dry-run validation, CAS updates, audit history, 1-click rollback, and Redis Pub/Sub invalidation
- [x] Hardened Docker Compose (`--auth`, `--requirepass`, `internal: true`, chiseled non-root runtime), isolated `MANAGEMENT_PORT=9090`, OTel tracing/metrics, and Prometheus/Grafana assets
- [x] Unit + Testcontainers Integration (`>= 90%` combined coverage gate) + NBomber E2E suite (with 15s time-series charts & payload throughput) + SHA-pinned CI
