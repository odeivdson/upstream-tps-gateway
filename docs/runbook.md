# Operational Runbook — `upstream-tps-gateway`

## 1. Dynamic Priority & Route Updates by PM (MongoDB)

Update configuration at runtime without restarting the gateway:

```bash
docker exec -it gw-mongodb mongosh gateway_db --eval '
  db.gateway_configs.updateOne(
    { _id: "active_config" },
    {
      $set: {
        configVersion: 2,
        previousConfigVersion: 1,
        updatedBy: "pm-manual",
        updatedAt: new Date().toISOString(),
        "lanes.$[p].baseTps": 12
      }
    },
    { arrayFilters: [{ "p.id": "payments" }] }
  )
'
```

Verify convergence via `GET /_internal/status` (using a `svc-readonly-ops` token) or Redis key `gw:status:global`. If `sum(baseTps) > globalMaxTps`, the gateway rejects the version and populates `lastValidationError`.

---

## 2. Incident Simulation

### Redis Outage
```bash
make chaos-redis
# Verify gw.redis.cb.state == 1 (Open) at /metrics
# Upstream provider continues receiving <= 25 TPS via FastCircularWindowLimiter
make chaos-redis-recover
# Wait for HalfOpen -> Closed + 1,000 ms anti-split-brain cooldown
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
| **`401 Unauthorized`** | Missing, expired, or invalid `aud`/`iss` JWT | Check `gw.auth.failures.total` at `/metrics` and JWT claims |
| **`403 Forbidden`** | `client_id` (`azp`) not in lane's `allowedClientIds` | Inspect `allowedClientIds` via `GET /_internal/snapshot` |
| **`429` (`X-Gateway-Decision: rate_limited_redis`)** | Own quota + idle slack exhausted in Redis | Normal under burst; caller should retry using `Retry-After` |
| **`429` (`X-Gateway-Decision: rate_limited_local`)** | Redis circuit `Open`; instance local cap reached | Check Redis health and `gw.redis.cb.state` |
| **`429` (`X-Gateway-Decision: upstream_passthru`)** | Upstream provider itself returned `429` | Triggers AIMD backoff; check `safetyMarginTps` and `replicaCount` |
| **`503` (`X-Gateway-Decision: lane_disabled`)** | Operational kill-switch (`enabled: false`) active | Inspect lane configuration in MongoDB |
