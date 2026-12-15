# Arquitetura — `upstream-tps-gateway`

## 1. Arquitetura Hexagonal (Ports & Adapters)

```
Gateway.Api (ControllerBase, Swagger, BackgroundWorkers, Health/Metrics)
   └──► Gateway.Application (Casos de Uso, Inbound/Outbound Ports)
           └──► Gateway.Domain (Snapshot, RouteMatcher, SnapshotValidator, LocalQuotaCalculator)
Gateway.Infrastructure (Implementa Ports: Redis Lua, Mongo Sync, CB Lock-Free, Anel Circular, JWKS Validator, YARP Forwarder, Telemetry)
```

- **`Gateway.Domain`**: Zero dependências de infraestrutura ou framework. Contém regras puras de matching de rotas, validação de invariantes (`sum(baseTps) <= globalMaxTps`) e rateio de cotas locais.
- **`Gateway.Application`**: Define os contratos (`IRateLimiter`, `ISnapshotProvider`, `ITokenValidator`, `IUpstreamAuthProvider`, `IStatusPublisher`, `IGatewayTelemetry`).
- **`Gateway.Infrastructure`**: Isola Redis (`StackExchange.Redis`), MongoDB (`MongoDB.Driver`), Keycloak JWKS (`HttpClient` + `System.IdentityModel.Tokens.Jwt`), YARP (`IHttpForwarder`) e OpenTelemetry.
- **`Gateway.Api`**: Orquestra o pipeline HTTP de entrada, health checks semânticos e endpoints operacionais `/_internal/*`.

## 2. Fluxo do *Hot Path* (Zero-Alloc / Zero-Disco)

1. **Autenticação Local:** `InboundJwtAuthValidator` extrai o token Bearer via `ReadOnlySpan<char>` e valida assinatura + claims (`iss`, `aud`, `exp`, `nbf`, `azp`) contra o conjunto JWKS publicado atomicamente via `Volatile.Read`. Falhas retornam `401` sem consumir cota.
2. **Resolução de Snapshot e Rota:** Lê o snapshot ativo via `Volatile.Read`. Aplica `RouteMatcher` (*longest-prefix* normalizado + precedência de método específico sobre `"*"`). Se não houver match, direciona à lane `default`.
3. **Kill-Switch e Autorização:** Se `enabled == false`, retorna `503 Service Unavailable` (`X-Gateway-Decision: lane_disabled`). Se `allowedClientIds` estiver preenchido e o `azp`/`client_id` não constar, retorna `403 Forbidden`.
4. **Admissão de TPS (Redis Lua ou Fallback Circular):**
   - Com circuito `Closed`: executa `EVALSHA` atômico no Redis (`15–30 ms` timeout).
   - Em falha/timeout do Redis: `LockFreeCircuitBreaker` transiciona para `Open` e desvia sem alocação para `FastCircularWindowLimiter` (anel `long[]` com `Stopwatch.GetTimestamp()`, saída rápida sem *spin*).
   - Em modo `enforcementMode = shadow`: executa o cálculo, registra `X-Gateway-Decision: would_rate_limit` e encaminha sem bloquear.
5. **Proxy de Fluxo Bruto (YARP):** `IHttpForwarder` sobre `SocketsHttpHandler` (`AllowAutoRedirect = false`, `AutomaticDecompression = None`) remove `Authorization` e headers *hop-by-hop*, aplica `IUpstreamAuthProvider` e transmite o stream bruto ao `fornecedor`.

## 3. Troca Atômica de Snapshot

O `MongoConfigSyncWorker` (`PeriodicTimer` 1–2s) lê `active_config`, verifica mudança de `configVersion`/hash, executa `SnapshotValidator`, pré-calcula tabelas de rotas e cotas locais fora do *hot path* e publica a nova instância imutável via `Interlocked.Exchange`.
