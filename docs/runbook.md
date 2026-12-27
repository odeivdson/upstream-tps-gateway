# Operational Runbook — `upstream-tps-gateway`

> **Port Isolation:** In default Docker Compose, the public proxy listens on `http://localhost:5000` (`GATEWAY_PORT=8080`), while `/metrics` and `/_internal/*` are isolated on **`http://localhost:9090`** (`MANAGEMENT_PORT=9090`). Requests to `/metrics` or `/_internal/*` on port `5000` return `404 Not Found`.

---

## 1. Dynamic Configuration Updates (Recommended: Control-Plane API)

Prefer the RBAC-protected Control-Plane API over direct database edits so every change is validated, CAS-checked, archived in `gateway_config_history`, and broadcast instantly via Redis Pub/Sub (`gw:config:invalidate`):

```bash
# 1. Obtain a token for svc-config-admin (using CONFIG_ADMIN_CLIENT_SECRET from .env)
ADMIN_TOKEN=$(curl -s -X POST "http://localhost:8080/realms/gateway-realm/protocol/openid-connect/token" \
  -d "grant_type=client_credentials" \
  -d "client_id=svc-config-admin" \
  -d "client_secret=${CONFIG_ADMIN_CLIENT_SECRET}" | jq -r .access_token)

# 2. Dry-run validation
curl -s -X POST http://localhost:9090/_internal/config/validate \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d @config.json

# 3. Atomic CAS update (must include expectedPreviousVersion and monotonic configVersion)
curl -s -X PUT http://localhost:9090/_internal/config \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d @config.json

# 4. Inspect audit history & 1-click rollback
curl -s http://localhost:9090/_internal/config/history?limit=10 \
  -H "Authorization: Bearer ${ADMIN_TOKEN}"

curl -s -X POST http://localhost:9090/_internal/config/rollback/1 \
  -H "Authorization: Bearer ${ADMIN_TOKEN}"
```

### Emergency Authenticated MongoDB Edit

```bash
docker exec -it gw-mongodb mongosh -u "<MONGO_ROOT_USER>" -p "<MONGO_ROOT_PASSWORD>" \
  --authenticationDatabase admin gateway_db --eval '
  db.gateway_configs.updateOne(
    { _id: "active_config" },
    {
      $set: {
        configVersion: 2,
        previousConfigVersion: 1,
        updatedBy: "sre-manual",
        updatedAt: new Date().toISOString(),
        "lanes.$[p].baseTps": 12
      }
    },
    { arrayFilters: [{ "p.id": "payments" }] }
  )
'
```

Verify convergence via `GET http://localhost:9090/_internal/status` (using a `svc-readonly-ops` token) or Redis key `gw:status:global` (per-instance keys: `gw:status:instances:{id}`). If `sum(lanes[].baseTps) > globalMaxTps - safetyMarginTps`, the gateway rejects the update and populates `lastRejectedVersion` and `lastValidationError`.

---

## 2. Incident Simulation

### Redis Outage
```bash
make chaos-redis
# Verify gw_redis_cb_state == 1 (Open) at http://localhost:9090/metrics
# Upstream provider continues receiving <= 25 TPS via FastCircularWindowLimiter
make chaos-redis-recover
# Wait for fenced HalfOpen probe -> Closed + 1,000 ms anti-split-brain cooldown
```

### MongoDB Outage
```bash
docker compose stop mongodb
# Gateway keeps serving traffic using the last valid snapshot
docker compose start mongodb
```

---

## 3. HTTP Status Diagnostics

| Symptom | Likely Cause | How to Confirm |
| :--- | :--- | :--- |
| **`400 Bad Request`** | Non-canonical/unsafe path (`//`, `..`, `;`, `%2f`, `%5c`) | Check `gw.requests.total{decision_source="invalid_path"}` |
| **`401 Unauthorized`** | Missing, expired, or invalid `aud`/`iss`/`RS256` JWT | Check `gw.auth.failures.total` at `:9090/metrics` and JWT claims |
| **`403 Forbidden`** | `client_id` (`azp`) not in lane's `allowedClientIds` (or missing ops/admin client) | Inspect `allowedClientIds` via `GET :9090/_internal/snapshot` |
| **`405 Method Not Allowed`** | Unmapped HTTP verb on a protected prefix or operational path hit on catch-all | Check `decision_source="method_not_allowed"` or `operational_blocked` |
| **`429` (`rate_limited_redis`)** | Own quota + idle slack exhausted in Redis | Retry using `Retry-After` / `X-Retry-After-Ms` |
| **`429` (`rate_limited_client_quota`)** | Caller hit lane's `maxTpsPerClient` fair-share limit | Check lane `maxTpsPerClient` config in `:9090/_internal/snapshot` |
| **`429` (`rate_limited_queue_full`)** | Bounded `PriorityWaitQueue` reached `MAX_QUEUE_SIZE` | Check `gw.queue.depth` and `gw.queue.rejected.total` |
| **`429` (`rate_limited_local`)** | Redis circuit `Open` or cooldown; instance local cap reached | Check Redis health and `gw.redis.cb.state` |
| **`429` (`upstream_passthru`)** | Upstream provider itself returned `429` | Triggers cluster AIMD backoff; check `safetyMarginTps` and `activeReplicas` |
| **`502` / `504`** | Upstream connection error (or SSRF block) / wall-clock timeout | Inspect gateway logs and `gw.upstream.cb.state` |
| **`503` (`lane_disabled`)** | Operational kill-switch (`enabled: false`) active | Inspect lane configuration via `:9090/_internal/snapshot` |
| **`503` (`jwks_not_loaded` / `snapshot_not_loaded`)** | Cold-start dependency not yet initialized | Check `GET http://localhost:5000/health/ready` |
