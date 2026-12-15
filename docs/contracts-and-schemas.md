# Contratos e Schemas — `upstream-tps-gateway`

## 1. Documento de Configuração no MongoDB (`gateway_db.gateway_configs`)

Documento único com `_id: "active_config"`.

### Exemplo Válido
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

### Exemplos Inválidos (Rejeitados pelo `SnapshotValidator`)
1. **Soma excede o teto global:** `sum(lanes[].baseTps) = 27 > globalMaxTps (25)`.
2. **Ausência da lane `default`:** Nenhuma lane com `id: "default"`.
3. **Prioridade da `default` maior que lane categorizada:** `default.priority = 1` enquanto `payments.priority = 2`.
4. **Rotas duplicadas/ambíguas após normalização:** `"/api/v1/orders/"` e `"/API/V1/ORDERS"` com mesmo `method`.

Em qualquer rejeição, o gateway mantém o último snapshot válido e expõe `lastRejectedVersion` e `lastValidationError` em `GET /_internal/status` e `gw:status:global`.

---

## 2. Chaves Online no Redis

| Chave | Tipo / TTL | Conteúdo |
| :--- | :--- | :--- |
| `gw:status:global` | JSON String (TTL `5s`) | `globalMaxTps`, `effectiveGlobalMaxTps`, `activeConfigVersion`, `lastRejectedVersion`, `lastValidationError`, `circuitBreakerState`, `activeReplicas`, `updatedAt` |
| `gw:status:lanes` | JSON String (TTL `5s`) | Lista por lane: `laneId`, `baseTps`, `priority`, `enabled`, `enforcementMode`, `current1sTps`, `borrowedTps` |
| `gw:instances:{id}` | String (TTL `3s`) | Heartbeat da réplica para descoberta dinâmica de `replicaCount` |

---

## 3. Catálogo de Métricas (`System.Diagnostics.Metrics`)

Todas as métricas usam `TagList` na *stack* (zero-alloc) e são exportadas em `/metrics`:

| Métrica | Tipo | Tags Principais | Descrição |
| :--- | :--- | :--- | :--- |
| `gw.requests.total` | Counter | `lane`, `status`, `decision_source` | Total de requisições (`rate_limited_redis`, `rate_limited_local`, `upstream_passthru`, `would_rate_limit`, `lane_disabled`) |
| `gw.quota.borrowed.total` | Counter | `lane` | Requisições admitidas via empréstimo de capacidade ociosa |
| `gw.redis.cb.state` | ObservableGauge | — | Estado atual do Circuit Breaker (`0=Closed`, `1=Open`, `2=HalfOpen`) |
| `gw.auth.failures.total` | Counter | `reason` | Falhas de autenticação (`401`) ou autorização por lane (`403`) |
| `gw.snapshot.reload.failures` | Counter | `reason` | Falhas de polling ou validação de snapshot no MongoDB |
| `gw.aimd.effective_max_tps` | ObservableGauge | — | Teto efetivo atual após ajuste AIMD |
| `gw.upstream.ratelimit.remaining` | Histogram / Gauge | `lane` | Valor observado de `X-RateLimit-Remaining` retornado pelo fornecedor |
| `gw.request.duration.ms` | Histogram | `lane`, `status` | Latência ponta a ponta no gateway (ms) |
| `gw.upstream.duration.ms` | Histogram | `lane`, `status` | Latência exclusiva da chamada ao fornecedor (ms) |
