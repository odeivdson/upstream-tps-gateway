# Contracts and Schemas — `upstream-tps-gateway`

## 1. MongoDB Configuration Document (`gateway_db.gateway_configs`)

Single versioned document with `_id: "active_config"`.

### Valid Example
```json
{
  "_id": "active_config",
  "configVersion": 2,
  "previousConfigVersion": 1,
  "updatedBy": "pm-portal",
  "updatedAt": "2026-12-15T15:00:00Z",
  "globalMaxTps": 25,
  "safetyMarginTps": 0,
  "lanes": [
    {
      "id": "payments",
      "baseTps": 10,
      "priority": 1,
      "enabled": true,
      "enforcementMode": "enforce",
      "allowedClientIds": ["svc-payments-client"],
      "routes": [
        { "method": "POST", "pathPrefix": "/api/v1/payments" }
      ]
    },
    {
      "id": "default",
      "baseTps": 2,
      "priority": 999,
      "enabled": true,
      "enforcementMode": "enforce",
      "allowedClientIds": [],
      "routes": []
    }
  ]
}
```

### Invalid Examples (Rejected by `SnapshotValidator`)
1. **Sum exceeds effective ceiling:** `sum(lanes[].baseTps) = 27 > globalMaxTps - safetyMarginTps (25)` (checked per upstream when `upstreams[]` is configured).
2. **Missing `default` lane:** No lane with `id: "default"`.
3. **`default` lane priority higher than categorized lane:** `default.priority = 1` while `payments.priority = 2`.
4. **Duplicate/ambiguous routes after normalization:** `"/api/v1/orders/"` and `"/API/V1/ORDERS"` with the same `method`.
5. **Disallowed upstream address (when SSRF protection enabled):** literal loopback, link-local/IMDS (`169.254.0.0/16`), RFC 1918, CGNAT, ULA, or IPv4-mapped IPv6 (`::ffff:127.0.0.1`).

On any rejection, the gateway keeps the last valid snapshot active and exposes `lastRejectedVersion` and `lastValidationError` via `GET /_internal/status` and `gw:status:global`.

---

## 2. Online Redis Keys

| Key | Type / TTL | Payload |
| :--- | :--- | :--- |
| `gw:status:global` | JSON String (TTL `5s`) | `instanceId`, `globalMaxTps`, `effectiveGlobalMaxTps`, `activeConfigVersion`, `lastRejectedVersion`, `lastValidationError`, `circuitBreakerState`, `activeReplicas`, `updatedAtUtc` |
| `gw:status:instances:{id}` | JSON String (TTL `5s`) | Per-instance diagnostic snapshot avoiding multi-replica overwrite |
| `gw:status:lanes` | JSON String (TTL `5s`) | Per-lane list: `laneId`, `baseTps`, `priority`, `enabled`, `enforcementMode`, `current1sTps`, `borrowedTps` |
| `gw:instances:{id}` | String (TTL `3s`) | Instance heartbeat for dynamic `replicaCount` discovery |
| `gw:instances:index` | Set (TTL `5m`) | Index of active gateway instance IDs |
| `gw:{upstreamId}:win:global` | Sorted Set (TTL `3s`) | Global `1,000 ms` sliding window timestamps (`nowMs:laneId:seq`) using Redis Cluster hash tag `{upstreamId}` (default: `gw:{default}:win:global`) |
| `gw:{upstreamId}:win:lane:{id}` | Sorted Set (TTL `3s`) | Per-lane `1,000 ms` sliding window timestamps (lowercased `upstreamId` and `laneId`) |
| `gw:{upstreamId}:win:lane:{id}:client:{azp}` | Sorted Set (TTL `3s`) | Optional per-client fair-share sub-quota window when `maxTpsPerClient` is configured |
| `gw:{upstreamId}:demand:priorities` | Sorted Set (TTL `3s`) | Active priority demand tracking for `headroomTps` reservation |
| `gw:{upstreamId}:aimd:reduction` / `gw:{upstreamId}:aimd:cooldown` / `gw:{upstreamId}:aimd:recovery_cooldown` | String (TTL `60s` / `1s` / `1s`) | Cluster-wide AIMD penalty coordination and distributed debounce (same `{upstreamId}` hash slot) |
| `gw:config:invalidate` | Pub/Sub channel | Instant configuration reload hint published by `/_internal/config` and subscribed by `MongoConfigSyncWorker` |

---

## 3. Metrics Catalog (`System.Diagnostics.Metrics`)

All metrics use stack-allocated `TagList` (zero-alloc) and are exported at `/metrics` on the dedicated management port (`MANAGEMENT_PORT=9090`):

| Metric | Type | Primary Tags | Description |
| :--- | :--- | :--- | :--- |
| `gw.requests.total` | Counter | `lane`, `status`, `decision_source` | Total requests (`rate_limited_redis`, `rate_limited_local`, `rate_limited_client_quota`, `rate_limited_queue_full`, `upstream_passthru`, `upstream_error`, `upstream_circuit_open`, `would_rate_limit`, `lane_disabled`, `invalid_path`, `operational_blocked`, `method_not_allowed`, `jwks_not_loaded`, `snapshot_not_loaded`) |
| `gw.quota.borrowed.total` | Counter | `lane` | Requests admitted via idle capacity borrowing |
| `gw.redis.cb.state` | ObservableGauge | — | Redis circuit breaker state (`0=Closed`, `1=Open`, `2=HalfOpen`) |
| `gw.upstream.cb.state` | ObservableGauge | `upstream` | Per-upstream `5xx` circuit breaker state (`0=Closed`, `1=Open`, `2=HalfOpen`) |
| `gw.auth.failures.total` | Counter | `reason` | Authentication (`401`) or lane authorization (`403`) failures |
| `gw.snapshot.reload.failures` | Counter | `reason` | MongoDB poll or snapshot validation failures |
| `gw.aimd.effective_max_tps` | ObservableGauge | `upstream` | Current effective global ceiling after AIMD adjustment per upstream |
| `gw.upstream.ratelimit.remaining` | Histogram | `lane` | Observed `X-RateLimit-Remaining` header from upstream |
| `gw.request.duration.ms` | Histogram | `lane`, `status`, `decision_source` | End-to-end gateway request latency (ms, explicit sub-5ms buckets) |
| `gw.upstream.duration.ms` | Histogram | `lane`, `status` | Upstream call duration (ms, explicit sub-5ms buckets) |
| `gw.redis.eval.duration.ms` | Histogram | `upstream`, `ok` | Redis Lua `EVALSHA` execution duration (ms, explicit sub-5ms buckets) |
| `gw.redis.eval.errors.total` | Counter | `upstream` | Failed Redis Lua `EVALSHA` executions |
| `gw.queue.wait.ms` | Histogram | `lane` | Bounded `PriorityWaitQueue` wait duration (ms, explicit sub-5ms buckets) |
| `gw.queue.rejected.total` | Counter | `lane` | Requests rejected because `PriorityWaitQueue` reached capacity |
| `gw.queue.depth` | ObservableGauge | — | Current in-flight depth of `PriorityWaitQueue` |

### Redis Lua Integer Decision Codes (`tps_sliding_window.lua`)
| Code | Meaning | HTTP Decision Header |
| :--- | :--- | :--- |
| `1` | `ALLOWED_OWN` | `upstream_passthru` |
| `2` | `ALLOWED_BORROWED` | `upstream_passthru` |
| `3` | `DENIED_GLOBAL_LIMIT` | `rate_limited_redis` |
| `4` | `DENIED_LANE_DISABLED` | `lane_disabled` |
| `5` | `DENIED_CLIENT_QUOTA` | `rate_limited_client_quota` |

---

## 4. Control-Plane API (`/_internal/config`)

Protected by `CONFIG_ADMIN_CLIENT_IDS` (**fail-closed** when empty; `.env.example` and `docker-compose.yml` use `svc-config-admin`):

| Endpoint | Method | Description |
| :--- | :--- | :--- |
| `/_internal/config/validate` | `POST` | Dry-run validation via `SnapshotValidator` (`200 OK` / `400 Bad Request`) |
| `/_internal/config` | `PUT` | CAS update (`expectedPreviousVersion`) with history archival in `gateway_config_history` and instant reload (`200` / `400` / `409`) |
| `/_internal/config/history?limit=20` | `GET` | Lists recent archived configuration versions sorted descending |
| `/_internal/config/rollback/{version}` | `POST` | Creates a new monotonic version from a historical snapshot and reloads immediately (`200` / `404` / `409`) |
