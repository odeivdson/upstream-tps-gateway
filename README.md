# upstream-tps-gateway

![Status](https://img.shields.io/badge/Status-Ready-brightgreen)
[![CI](https://github.com/odeivdson/upstream-tps-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/odeivdson/upstream-tps-gateway/actions/workflows/ci.yml)
![.NET](https://img.shields.io/badge/.NET-10.0-512BD4)
![TypeScript](https://img.shields.io/badge/TypeScript-NestJS-E0234E)
![Redis](https://img.shields.io/badge/Redis-Lua%20Atomic-DC382D)
![MongoDB](https://img.shields.io/badge/MongoDB-Dynamic%20Config-47A248)
![Keycloak](https://img.shields.io/badge/Auth-Keycloak%20JWKS-4D4D4D)

A high-performance **TPS Control & Dynamic Prioritization Gateway** enforcing a strict **25 TPS global upstream ceiling** across prioritized service lanes — featuring **up to 100% idle capacity borrowing**, **FIFO tie-breaking**, **automatic reclamation**, **lock-free circuit breaking**, and **zero-allocation hot-path routing** built with **.NET 10 (Hexagonal Architecture + YARP `IHttpForwarder`)**, **Redis Lua**, **MongoDB**, **Keycloak JWKS**, and **NestJS** simulators.

---

## Problem & Solution

When an external upstream provider enforces a strict global ceiling (e.g., **25 TPS**) and rejects bursts with `HTTP 429 Too Many Requests`, uncoordinated callers starve critical traffic or waste idle capacity.

This project solves the problem by:
- Slicing the global 25 TPS budget across **4+ dynamically configured lanes** plus a mandatory `default` lane in **MongoDB**, converged atomically via `Interlocked.Exchange` without restarting.
- Executing an **atomic Redis Lua sliding window** (`EVALSHA`) that grants guaranteed `baseTps`, lends up to **100% of idle capacity** by priority + FIFO arrival order, and automatically reclaims capacity within `1,000 ms`.
- Failing over seamlessly via a **Lock-Free Circuit Breaker** to a **zero-allocation `FastCircularWindowLimiter`** (with instance-level cap and fractional windows to prevent starvation) during Redis outages, plus **AIMD** adaptive backoff on unexpected upstream `429`s.
- Validating inbound **Keycloak `client_credentials` JWTs** locally against an in-memory **JWKS cache** (single-flight refresh) and streaming raw payloads through **YARP `IHttpForwarder`** without deserialization.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["app-client (NestJS)"] -->|"1. POST /token (client_credentials)"| KC["Keycloak (JWKS)"]
    Client -->|"2. HTTP + Bearer JWT"| GW["Gateway (.NET 10 + YARP IHttpForwarder)"]
    GW -.->|"JWKS Cache (single-flight)"| KC
    GW -->|"3. EVALSHA (25 TPS Sliding Window)"| RD["Redis"]
    GW -.->|"4. Poll 1.5s (Single Snapshot)"| MG["MongoDB"]
    GW -.->|"5. Heartbeat + Online Status (350ms)"| RD
    GW -->|"6. Raw Stream Proxy (<= 25 TPS)"| UP["fornecedor (NestJS - Strict 25 TPS Cap)"]
```

---

## Repository Structure

```text
├── .github/workflows/     # CI pipeline (.NET 10 build/test + NestJS builds)
├── docs/
│   ├── architecture.md    # Hexagonal architecture, hot path, and resilience flow
│   ├── contracts-and-schemas.md
│   ├── runbook.md         # Live PM updates, incident simulation, and diagnostics
│   └── adr/               # Architecture Decision Records (ADR-001 to ADR-004)
├── seed/
│   ├── mongo-init.js      # Versioned active_config seed + config history
│   └── keycloak-realm.json# Realm, client_credentials clients & Audience mapper
├── src/
│   ├── gateway/           # .NET 10 Solution (Gateway.slnx), Hexagonal layers & xUnit tests
│   ├── fornecedor/        # NestJS external provider simulator (strict 25 TPS sliding window)
│   └── app-client/        # NestJS concurrent client simulator with Keycloak & 429 retry
├── tests/e2e/             # Automated xUnit + NBomber E2E suite (7 scenarios)
├── docker-compose.yml     # Full local ecosystem (Keycloak, Redis, MongoDB, Fornecedor, Gateway)
└── Makefile               # Developer shortcuts (up, down, build, test-unit, test-e2e, chaos-redis)
```

---

## Quick Start

### 1. Run the Full Ecosystem Locally

**macOS / Linux:**
```bash
# Start Keycloak, Redis, MongoDB, Fornecedor, and Gateway
make up

# Run unit tests & full E2E suite (xUnit + NBomber)
make test-unit
make test-e2e

# Tear down
make down
```

**Windows (PowerShell):**
```powershell
docker compose up --build -d
dotnet test src/gateway/Gateway.UnitTests/Gateway.UnitTests.csproj
dotnet test tests/e2e/Gateway.E2E.Tests/Gateway.E2E.Tests.csproj
docker compose down -v
```

### Service Health Checklist

| Service | Verification Endpoint / Command | Expected Result |
| :--- | :--- | :--- |
| **Keycloak** | `GET http://localhost:8080/realms/gateway-realm/.well-known/openid-configuration` | `200 OK` with `jwks_uri` |
| **Redis** | `docker exec gw-redis redis-cli ping` | `PONG` |
| **MongoDB** | `docker exec gw-mongodb mongosh --quiet --eval "db.getSiblingDB('gateway_db').gateway_configs.findOne({_id:'active_config'}).configVersion"` | `1` |
| **Fornecedor** | `GET http://localhost:3001/health` | `200 OK` (`maxTps: 25`) |
| **Gateway (Live)** | `GET http://localhost:5000/health/live` | `200 OK` |
| **Gateway (Ready)** | `GET http://localhost:5000/health/ready` | `200 OK` (after MongoDB + JWKS load) |
| **Metrics** | `GET http://localhost:5000/metrics` | Prometheus metrics (`gw_*`) |

---

## Environment Variables (`Gateway.Api`)

| Variable | Default | Unit | Operational Impact |
| :--- | :--- | :--- | :--- |
| `UPSTREAM_BASE_URL` | `http://fornecedor:3001` | URL | Target base URL for raw stream proxying |
| `REDIS_CONNECTION` | `redis:6379,abortConnect=false,syncTimeout=25,asyncTimeout=25` | ConnStr | Short timeout (15–30 ms) prevents thread blocking on Redis degradation |
| `MONGODB_CONNECTION` | `mongodb://mongodb:27017` | ConnStr | Source of truth for dynamic lane configuration |
| `MONGODB_DATABASE` | `gateway_db` | Name | Configuration and history database |
| `MONGODB_CONFIG_COLLECTION` | `gateway_configs` | Name | Collection holding the `active_config` document |
| `KEYCLOAK_ISSUER` | `http://keycloak:8080/realms/gateway-realm` | URL | Default expected `iss` claim |
| `KEYCLOAK_VALID_ISSUERS` | `KEYCLOAK_ISSUER` | CSV URLs | Optional comma-separated list of accepted JWT `iss` values |
| `KEYCLOAK_JWKS_URL` | `http://keycloak:8080/realms/gateway-realm/protocol/openid-connect/certs` | URL | JWKS public keys endpoint |
| `KEYCLOAK_AUDIENCE` | `upstream-tps-gateway` | String | Required `aud` claim on inbound JWTs |
| `GATEWAY_INSTANCE_ID` | `gw-replica-1` | String | Instance identifier for `gw:instances:{id}` heartbeat |
| `GATEWAY_REPLICA_COUNT` | `1` | Integer | Static replica count fallback when Redis is unavailable |
| `SAFETY_MARGIN_TPS` | `0` | TPS | Safety margin subtracted from `globalMaxTps` in Redis (`>0` in prod for network jitter) |

---

## Detailed Documentation

- [docs/architecture.md](docs/architecture.md) — Hexagonal architecture, hot path, and resilience flow
- [docs/contracts-and-schemas.md](docs/contracts-and-schemas.md) — MongoDB schemas, Redis online keys, and metrics catalog
- [docs/runbook.md](docs/runbook.md) — PM live updates, `401`/`429`/`503` diagnostics, and chaos simulation
- ADRs: [ADR-001](docs/adr/ADR-001-runtime-controllers-raw-proxy.md), [ADR-002](docs/adr/ADR-002-redis-lua-sliding-window-borrow.md), [ADR-003](docs/adr/ADR-003-lockfree-cb-and-circular-fallback.md), [ADR-004](docs/adr/ADR-004-keycloak-singleflight-jwks-cache.md)

---

## Roadmap

- [x] Repository structure, Docker Compose ecosystem, Keycloak/MongoDB seeds, and `fornecedor` simulator
- [x] Hexagonal domain core (`Gateway.Domain` + `Gateway.Application`) with zero-alloc `RouteMatcher` and `SnapshotValidator`
- [x] Atomic Redis Lua sliding window, `LockFreeCircuitBreaker`, `FastCircularWindowLimiter`, and AIMD backoff
- [x] `MongoConfigSyncWorker`, Keycloak JWKS `InboundJwtAuthValidator`, and YARP `IHttpForwarder` catch-all proxy
- [x] Online Redis status publisher, zero-alloc OpenTelemetry `/metrics`, `/_internal/*` diagnostics, and `app-client` simulator
- [x] Automated E2E suite (xUnit + NBomber) covering load, dynamic mutations, and chaos scenarios + CI
