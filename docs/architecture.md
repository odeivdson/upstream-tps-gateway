# Architecture — `upstream-tps-gateway`

## 1. Hexagonal Architecture (Ports & Adapters)

```text
Gateway.Api (Controllers, Management Port :9090, OTel, Healthcheck Mode)
   └──► Gateway.Application (Inbound & Outbound Ports)
           └──► Gateway.Domain (Immutable Snapshot, RouteMatcher, SnapshotValidator, UpstreamIpGuard, LocalQuotaCalculator)
Gateway.Infrastructure (Redis Lua, Cluster AIMD, Mongo Sync + Pub/Sub, Lock-Free CB, Circular Fallback, Bulkhead, JWKS Validator, Telemetry)
```

- **`Gateway.Domain`**: Zero external NuGet dependencies. Holds immutable models (`GatewaySnapshot`, `LaneConfig`, `UpstreamConfig`, `QuotaDecision`), `RouteMatcher` (`ReadOnlySpan<char>`), `SnapshotValidator` (`sum(lanes[].baseTps) <= globalMaxTps - safetyMarginTps` per upstream), `UpstreamIpGuard` (IPv4-mapped IPv6 unwrap + RFC 1918/CGNAT/IMDS/ULA blocking), and `LocalQuotaCalculator`.
- **`Gateway.Application`**: Defines ports (`ITokenValidator`, `IRateLimiter`, `ISnapshotProvider`, `IConfigMutationStore`, `IUpstreamAuthProvider`, `IAimdController`, `IReplicaDiscovery`, `IGatewayTelemetry`).
- **`Gateway.Infrastructure`**: Concrete adapters for Redis Lua (`EVALSHA` with `{upstreamId}` hash tags), `ResilientRateLimiter`, `LockFreeCircuitBreaker`, `FastCircularWindowLimiter`, `RedisClusterAimdController`, `UpstreamCircuitBreakerRegistry`, `PriorityWaitQueue`, `PriorityBulkheadInvoker`, `InboundJwtAuthValidator`, `UpstreamAuthProviders` (`apikey` / `oauth2` / `mtls` / `noop`), `MongoConfigSyncWorker` (polling + Pub/Sub), `MongoConfigMutationStore` (CAS + history + rollback), `GatewayTelemetry`, and `RedisStatusPublisher`.
- **`Gateway.Api`**: ASP.NET Core host with bidirectional port isolation (`GATEWAY_PORT=8080` public proxy vs. `MANAGEMENT_PORT=9090` for `/metrics` and `/_internal/*`), built-in `--healthcheck` CLI mode for chiseled containers, and OpenTelemetry Prometheus + W3C/OTLP tracing.

## 2. Hot Path Flow

1. **Path Canonicalization & Operational Guard:** Rejects unsafe non-canonical paths (`//`, `/./`, `/../`, `;`, `%2f`, `%5c`) with `400 Bad Request` and blocks operational prefixes (`/health`, `/_internal`, `/metrics`, `/swagger`) on the catch-all route with `405 Method Not Allowed`.
2. **Local Async JWT Authentication:** `InboundJwtAuthValidator.ValidateBearerHeaderAsync` verifies tokens against the atomically published JWKS snapshot (`Volatile.Read`) and a bounded `SHA-256` token cache (invalidated by expiration or JWKS epoch). Enforces `RS256`, issuer/audience/lifetime, and bounded unknown-`kid` single-flight refresh with cooldown. Returns `503` while `jwks_not_loaded` and `401` on invalid tokens before consuming TPS quota.
3. **Snapshot & Route Resolution:** Reads `GatewaySnapshot` via `Volatile.Read` and calls `RouteMatcher.MatchDetailed` (normalized longest-prefix + specific HTTP method precedence over `"*"`). Paths matching a protected prefix with an unmapped HTTP verb return `405 Method Not Allowed` instead of falling through to `default`.
4. **Kill-Switch & Lane Authorization:** Disabled lanes (`enabled == false`) return `503 Service Unavailable` (`X-Gateway-Decision: lane_disabled`) before checking `allowedClientIds` (`403 Forbidden`).
5. **TPS Admission & Optional Micro-Queue:**
   - `Closed` circuit: executes cluster-safe atomic Redis Lua `EVALSHA` (`gw:{upstreamId}:*`, `15–30 ms` timeout) with optional per-client fair-share sub-quota (`maxTpsPerClient`) and `headroomTps` reservation for active higher-priority lanes.
   - `EnforcementMode.Shadow`: evaluates read-only without mutating `gw:{upstreamId}:win:global`, `gw:{upstreamId}:demand:priorities`, `InstanceLimiter`, or AIMD feedback.
   - `Open` / `HalfOpen` / cooldown: `LockFreeCircuitBreaker` (with generation-fenced probe tokens) fails over to pre-allocated `FastCircularWindowLimiter` rings with composite slot rollback when `InstanceLimiter` denies.
   - Optional `PriorityWaitQueue` (`MAX_QUEUE_WAIT_MS > 0`): absorbs brief bursts in priority + FIFO order instead of immediate `429` rejections.
6. **Raw Stream Proxy (YARP):** `IHttpForwarder` with singleton `GatewayHttpTransformer` and `PriorityBulkheadInvoker` (priority-separated connection pools per upstream + delayed disposal of retired invokers + optional DNS-rebinding SSRF guard) strips untrusted inbound/outbound headers, applies `IUpstreamAuthProvider`, propagates validated `X-Correlation-Id` and W3C `traceparent`, and streams raw bytes under a hard wall-clock timeout.

## 3. Atomic Snapshot Convergence & Control-Plane

- `MongoConfigSyncWorker` reads `active_config` on a `1.5s` `PeriodicTimer` **and** subscribes to Redis Pub/Sub channel `gw:config:invalidate` for instant cross-replica reloads.
- Updates validate strict BSON types, deduplicate rejected hashes, enforce monotonic `configVersion`, and swap immutable `SnapshotState` atomically via `Interlocked.Exchange`.
- `InternalConfigController` (`/_internal/config` on `MANAGEMENT_PORT=9090`) provides RBAC-protected dry-run validation, CAS updates, `gateway_config_history` auditing, and 1-click rollback.
