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
1. **Sum exceeds global ceiling:** `sum(lanes[].baseTps) = 27 > globalMaxTps (25)`.
2. **Missing `default` lane:** No lane with `id: "default"`.
3. **`default` lane priority higher than categorized lane:** `default.priority = 1` while `payments.priority = 2`.
4. **Duplicate/ambiguous routes after normalization:** `"/api/v1/orders/"` and `"/API/V1/ORDERS"` with the same `method`.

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
| `gw:win:global` | Sorted Set (TTL `3s`) | Global `1,000 ms` sliding window timestamps (`nowMs:laneId:seq`) |
| `gw:win:lane:{id}` | Sorted Set (TTL `3s`) | Per-lane `1,000 ms` sliding window timestamps |
| `gw:demand:priorities` | Sorted Set (TTL `3s`) | Active priority demand tracking for `headroomTps` reservation |

---

## 3. Metrics Catalog (`System.Diagnostics.Metrics`)

All metrics use stack-allocated `TagList` (zero-alloc) and are exported at `/metrics`:

| Metric | Type | Primary Tags | Description |
| :--- | :--- | :--- | :--- |
| `gw.requests.total` | Counter | `lane`, `status`, `decision_source` | Total requests (`rate_limited_redis`, `rate_limited_local`, `upstream_passthru`, `upstream_error`, `would_rate_limit`, `lane_disabled`, `invalid_path`, `operational_blocked`, `method_not_allowed`, `jwks_not_loaded`, `snapshot_not_loaded`) |
| `gw.quota.borrowed.total` | Counter | `lane` | Requests admitted via idle capacity borrowing |
| `gw.redis.cb.state` | ObservableGauge | — | Circuit breaker state (`0=Closed`, `1=Open`, `2=HalfOpen`) |
| `gw.auth.failures.total` | Counter | `reason` | Authentication (`401`) or lane authorization (`403`) failures |
| `gw.snapshot.reload.failures` | Counter | `reason` | MongoDB poll or snapshot validation failures |
| `gw.aimd.effective_max_tps` | ObservableGauge | — | Current effective global ceiling after AIMD adjustment |
| `gw.upstream.ratelimit.remaining` | Histogram | `lane` | Observed `X-RateLimit-Remaining` header from upstream |
| `gw.request.duration.ms` | Histogram | `lane`, `status`, `decision_source` | End-to-end gateway request latency (ms, explicit sub-5ms buckets) |
| `gw.upstream.duration.ms` | Histogram | `lane`, `status` | Upstream call duration (ms, explicit sub-5ms buckets) |

---

## 4. Control-Plane API (`/_internal/config`)

Protected by `CONFIG_ADMIN_CLIENT_IDS` (defaults to `svc-readonly-ops`):

| Endpoint | Method | Description |
| :--- | :--- | :--- |
| `/_internal/config/validate` | `POST` | Dry-run validation via `SnapshotValidator` (`200 OK` / `400 Bad Request`) |
| `/_internal/config` | `PUT` | CAS update (`expectedPreviousVersion`) with history archival in `gateway_config_history` and instant reload (`200` / `400` / `409`) |
| `/_internal/config/history?limit=20` | `GET` | Lists recent archived configuration versions sorted descending |
| `/_internal/config/rollback/{version}` | `POST` | Creates a new monotonic version from a historical snapshot and reloads immediately (`200` / `404` / `409`) |
