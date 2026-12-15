# Upstream TPS Gateway

An intermediate gateway providing strict **global TPS enforcement (default 25 TPS)** and **dynamic lane prioritization** with up to 100% idle capacity borrowing, FIFO tie-breaking, automatic reclamation, and zero-allocation local resilience.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["app-client (NestJS)"] -->|"1. POST /token (client_credentials)"| KC["Keycloak (JWKS)"]
    Client -->|"2. HTTP + Bearer JWT"| GW["Gateway (.NET 10 + YARP IHttpForwarder)"]
    GW -.->|"JWKS Cache (single-flight)"| KC
    GW -->|"3. EVALSHA (25 TPS Sliding Window)"| RD["Redis"]
    GW -.->|"4. Poll 1-2s (Single Snapshot)"| MG["MongoDB"]
    GW -.->|"5. Heartbeat + Online Status (250-500ms)"| RD
    GW -->|"6. Raw Stream Proxy (<= 25 TPS)"| UP["fornecedor (NestJS - Strict 25 TPS Cap)"]
```

### Key Capabilities
- **Slicing & Up to 100% Idle Borrowing:** Splits the global 25 TPS budget across 4+ dynamically configured MongoDB lanes plus a mandatory `default` lane. Idle capacity is borrowed according to lane priority and arrival order (FIFO), with automatic reclamation within `1,000 ms`.
- **Lean Hot Path:** Zero synchronous MongoDB or Keycloak calls on requests, zero disk writes, and raw stream forwarding via `Yarp.ReverseProxy` (`IHttpForwarder`) + `SocketsHttpHandler` without payload deserialization.
- **Lock-Free Resilience:** `LockFreeCircuitBreaker` fails over to `FastCircularWindowLimiter` (zero-allocation, fast-fail without spin, fractional overflow windows to prevent starvation) during Redis outages, with an anti-split-brain cooldown on recovery.
- **Authentication & Authorization:** Keycloak `client_credentials` JWTs validated locally against an in-memory JWKS cache, with optional per-lane `allowedClientIds` enforcement.

---

## Quickstart (1 Command)

```bash
docker compose up --build -d
```

Or via `Makefile`:

```bash
make up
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
