# Architecture — `upstream-tps-gateway`

## 1. Hexagonal Architecture (Ports & Adapters)

```
Gateway.Api (ControllerBase, Swagger, BackgroundWorkers, Health/Metrics)
   └──► Gateway.Application (Use Cases, Inbound/Outbound Ports)
           └──► Gateway.Domain (Snapshot, RouteMatcher, SnapshotValidator, LocalQuotaCalculator)
Gateway.Infrastructure (Adapter Implementations: Redis Lua, Mongo Sync, Lock-Free CB, Circular Limiter, JWKS Validator, YARP Forwarder, Telemetry)
```

- **`Gateway.Domain`**: Zero external or framework dependencies. Contains pure route matching, invariant validation (`sum(baseTps) <= globalMaxTps`), and local quota calculation rules.
- **`Gateway.Application`**: Defines inbound/outbound ports (`IRateLimiter`, `ISnapshotProvider`, `ITokenValidator`, `IUpstreamAuthProvider`, `IAimdController`, `IReplicaDiscovery`, `IGatewayTelemetry`).
- **`Gateway.Infrastructure`**: Isolates Redis (`StackExchange.Redis`), MongoDB (`MongoDB.Driver`), Keycloak JWKS (`HttpClient` + `JsonWebTokenHandler`), YARP (`IHttpForwarder`), and OpenTelemetry.
- **`Gateway.Api`**: Orchestrates the inbound HTTP pipeline, semantic health probes, and `/_internal/*` operational diagnostics.

## 2. Hot Path Flow (Zero-Alloc / Zero-Disk)

1. **Local JWT Authentication:** `InboundJwtAuthValidator` parses `Authorization: Bearer ...` via `ReadOnlySpan<char>` and validates signature + claims (`iss`, `aud`, `exp`, `nbf`, `azp`) against the atomically published JWKS snapshot (`Volatile.Read`). Invalid/missing tokens return `401` before consuming any TPS quota.
2. **Snapshot & Route Resolution:** Reads the active immutable snapshot via `Volatile.Read` and applies `RouteMatcher` (normalized longest-prefix + specific HTTP method precedence over `"*"`). Unmatched paths fall back to the `default` lane.
3. **Kill-Switch & Lane Authorization:** If `enabled == false`, returns `503 Service Unavailable` (`X-Gateway-Decision: lane_disabled`). If `allowedClientIds` is non-empty and does not contain `azp`/`client_id`, returns `403 Forbidden`.
4. **TPS Admission (Redis Lua or Circular Fallback):**
   - `Closed` circuit: executes atomic `EVALSHA` in Redis (`15–30 ms` timeout).
   - Redis failure/timeout: `LockFreeCircuitBreaker` opens and fails over without allocations to `FastCircularWindowLimiter` (pre-allocated `long[]` ring with `Stopwatch.GetTimestamp()`, fast-fail without spin) bounded by an instance-level global limiter.
   - `enforcementMode = shadow`: evaluates quota, sets `X-Gateway-Decision: would_rate_limit`, and forwards without blocking.
5. **Raw Stream Proxy (YARP):** `IHttpForwarder` over `SocketsHttpHandler` (`AllowAutoRedirect = false`, `AutomaticDecompression = None`) strips `Authorization` and hop-by-hop headers, applies `IUpstreamAuthProvider`, propagates `traceparent`/`X-Correlation-Id`, and streams raw bytes to the upstream provider.

## 3. Atomic Snapshot Swapping

`MongoConfigSyncWorker` (`PeriodicTimer` 1.5s) reads `active_config`, checks for SHA-256 hash changes, runs `SnapshotValidator`, pre-computes route tables, and swaps the immutable `GatewaySnapshot` reference via `Interlocked.Exchange`.
