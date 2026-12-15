# Runbook Operacional — `upstream-tps-gateway`

## 1. Alteração Dinâmica de Prioridades e Rotas pelo PM (MongoDB)

Para alterar a configuração em tempo real sem reiniciar o gateway:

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

Valide a convergência consultando `GET /_internal/status` (com token de `svc-readonly-ops`) ou a chave Redis `gw:status:global`. Se `sum(baseTps) > globalMaxTps`, o gateway rejeitará a versão e preencherá `lastValidationError`.

---

## 2. Simulação de Incidentes

### Queda do Redis
```bash
make chaos-redis
# Verifique gw.redis.cb.state == 1 (Open) em /metrics
# O fornecedor continua recebendo <= 25 TPS via FastCircularWindowLimiter
make chaos-redis-recover
# Aguarde HalfOpen -> Closed + cooldown de 1.000 ms
```

### Queda do MongoDB
```bash
docker compose stop mongodb
# O gateway mantém o último snapshot válido e continua atendendo normalmente
docker compose start mongodb
```

---

## 3. Diagnóstico Rápido de Códigos HTTP

| Sintoma | Causa Provável | Como Confirmar |
| :--- | :--- | :--- |
| **`401 Unauthorized`** | Token ausente, expirado ou `aud`/`iss` inválido | Verificar `gw.auth.failures.total` em `/metrics` e claims do JWT |
| **`403 Forbidden`** | `client_id` (`azp`) fora de `allowedClientIds` da lane | Inspecionar `allowedClientIds` em `GET /_internal/snapshot` |
| **`429` (`X-Gateway-Decision: rate_limited_redis`)** | Cota própria + sobra global esgotadas no Redis | Normal sob excesso de carga; cliente deve aplicar retry com `Retry-After` |
| **`429` (`X-Gateway-Decision: rate_limited_local`)** | Redis em circuito `Open`; limite local da réplica atingido | Verificar saúde do Redis e `gw.redis.cb.state` |
| **`429` (`X-Gateway-Decision: upstream_passthru`)** | O próprio `fornecedor` retornou `429` | Aciona AIMD no gateway; verificar `safetyMarginTps` e `replicaCount` |
| **`503` (`X-Gateway-Decision: lane_disabled`)** | Kill-switch (`enabled: false`) ativo na lane | Verificar configuração da lane no MongoDB |
