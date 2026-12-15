# Upstream TPS Gateway

Gateway intermediário de controle estrito de **TPS global (padrão 25 TPS)** e **priorização dinâmica entre *lanes*** com empréstimo elástico de capacidade ociosa (até 100%), desempate FIFO, devolução automática e resiliência local *zero-alloc*.

---

## Visão Geral da Arquitetura

```mermaid
flowchart LR
    Client["app-client (NestJS)"] -->|"1. POST /token (client_credentials)"| KC["Keycloak (JWKS)"]
    Client -->|"2. HTTP + Bearer JWT"| GW["Gateway (.NET 10 + YARP IHttpForwarder)"]
    GW -.->|"JWKS Cache (single-flight)"| KC
    GW -->|"3. EVALSHA (Janela Deslizante 25 TPS)"| RD["Redis"]
    GW -.->|"4. Poll 1-2s (Snapshot único)"| MG["MongoDB"]
    GW -.->|"5. Heartbeat + Status Online (250-500ms)"| RD
    GW -->|"6. Raw Stream Proxy (<= 25 TPS)"| UP["fornecedor (NestJS - Teto 25 TPS)"]
```

### Principais Características
- **Fatiamento e Empréstimo até 100%:** Divide os 25 TPS globais entre 4+ *lanes* configuradas dinamicamente no MongoDB + *lane* `default` obrigatória. Capacidade ociosa é emprestada respeitando prioridade e ordem de chegada (FIFO), com devolução automática em até `1.000 ms`.
- **Hot Path Enxuto:** Sem leitura síncrona de MongoDB/Keycloak por requisição, sem escrita em disco, payload encaminhado como fluxo bruto via `Yarp.ReverseProxy` (`IHttpForwarder`) + `SocketsHttpHandler`.
- **Resiliência Lock-Free:** `LockFreeCircuitBreaker` desvia para `FastCircularWindowLimiter` (zero-alloc, saída rápida sem spin, janela fracionada anti-*starvation*) em falhas do Redis, com *cooldown* anti-*split-brain* na recuperação.
- **Autenticação e Autorização:** JWT emitido via `client_credentials` no Keycloak, validado localmente contra cache JWKS em memória e autorização opcional por `allowedClientIds` na *lane*.

---

## Quickstart (1 Comando)

```bash
docker compose up --build -d
```

Ou via `Makefile`:

```bash
make up
```

### Checklist de Verificação de Saúde

| Serviço | Endpoint / Comando de Verificação | Resultado Esperado |
| :--- | :--- | :--- |
| **Keycloak** | `GET http://localhost:8080/realms/gateway-realm/.well-known/openid-configuration` | `200 OK` com `jwks_uri` |
| **Redis** | `docker exec gw-redis redis-cli ping` | `PONG` |
| **MongoDB** | `docker exec gw-mongodb mongosh --quiet --eval "db.getSiblingDB('gateway_db').gateway_configs.findOne({_id:'active_config'}).configVersion"` | `1` |
| **Fornecedor** | `GET http://localhost:3001/health` | `200 OK` (`maxTps: 25`) |
| **Gateway (Live)** | `GET http://localhost:5000/health/live` | `200 OK` |
| **Gateway (Ready)** | `GET http://localhost:5000/health/ready` | `200 OK` (após carregar MongoDB + JWKS) |

---

## Mapa de Variáveis de Ambiente (`Gateway.Api`)

| Variável | Padrão | Unidade | Impacto Operacional |
| :--- | :--- | :--- | :--- |
| `UPSTREAM_BASE_URL` | `http://fornecedor:3001` | URL | Destino do proxy de fluxo bruto |
| `REDIS_CONNECTION` | `redis:6379,abortConnect=false,syncTimeout=25,asyncTimeout=25` | ConnStr | Timeout curto (15–30 ms) protege contra travamento quando Redis oscila |
| `MONGODB_CONNECTION` | `mongodb://mongodb:27017` | ConnStr | Fonte de verdade da configuração dinâmica |
| `MONGODB_DATABASE` | `gateway_db` | Nome | Banco de configuração e histórico |
| `MONGODB_CONFIG_COLLECTION` | `gateway_configs` | Nome | Coleção do documento único `active_config` |
| `KEYCLOAK_ISSUER` | `http://keycloak:8080/realms/gateway-realm` | URL | Claim `iss` exigida na validação JWT |
| `KEYCLOAK_JWKS_URL` | `http://keycloak:8080/realms/gateway-realm/protocol/openid-connect/certs` | URL | Endpoint das chaves públicas JWKS |
| `KEYCLOAK_AUDIENCE` | `upstream-tps-gateway` | String | Claim `aud` exigida nos tokens de entrada |
| `GATEWAY_INSTANCE_ID` | `gw-replica-1` | String | Identificador da réplica para heartbeat em `gw:instances:{id}` |
| `GATEWAY_REPLICA_COUNT` | `1` | Inteiro | Fallback estático de réplicas se Redis estiver indisponível |
| `SAFETY_MARGIN_TPS` | `0` | TPS | Margem subtraída do `globalMaxTps` no Redis (use `>0` em prod para compensar jitter) |

---

## Documentação Detalhada
- [docs/architecture.md](file:///c:/Projects/upstream-tps-gateway/docs/architecture.md) — Arquitetura Hexagonal, *hot path* e fluxo de resiliência
- [docs/contracts-and-schemas.md](file:///c:/Projects/upstream-tps-gateway/docs/contracts-and-schemas.md) — Contratos MongoDB, chaves Redis online e catálogo de métricas
- [docs/runbook.md](file:///c:/Projects/upstream-tps-gateway/docs/runbook.md) — Operação pelo PM, diagnóstico de `401`/`429`/`503` e simulação de falhas
- ADRs: [ADR-001](file:///c:/Projects/upstream-tps-gateway/docs/adr/ADR-001-runtime-controllers-raw-proxy.md), [ADR-002](file:///c:/Projects/upstream-tps-gateway/docs/adr/ADR-002-redis-lua-sliding-window-borrow.md), [ADR-003](file:///c:/Projects/upstream-tps-gateway/docs/adr/ADR-003-lockfree-cb-and-circular-fallback.md), [ADR-004](file:///c:/Projects/upstream-tps-gateway/docs/adr/ADR-004-keycloak-singleflight-jwks-cache.md)
