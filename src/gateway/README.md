# Gateway de Controle de TPS (`src/gateway`)

Implementação em **.NET 10 (JIT padrão, sem Native AOT)** seguindo **Arquitetura Hexagonal (Ports & Adapters)** com `ControllerBase` + Swagger e proxy de fluxo bruto via `Yarp.ReverseProxy` (`IHttpForwarder`).

## Estrutura de Camadas

- **`Gateway.Domain`**: Regras puras de domínio (entidades de snapshot, `SnapshotValidator`, `RouteMatcher`, `LocalQuotaCalculator`, decisões de cota). Zero dependências externas.
- **`Gateway.Application`**: Casos de uso e Ports (`IRateLimiter`, `ISnapshotProvider`, `ITokenValidator`, `IUpstreamAuthProvider`, `IStatusPublisher`, `IGatewayTelemetry`).
- **`Gateway.Infrastructure`**: Adaptadores concretos (Redis Lua `EVALSHA`, `MongoConfigSyncWorker`, `LockFreeCircuitBreaker`, `FastCircularWindowLimiter`, `AimdCeilingController`, `InboundJwtAuthValidator` com cache JWKS *single-flight*, `RedisStatusPublisher`, `GatewayTelemetry`).
- **`Gateway.Api`**: `ControllerBase` catch-all + YARP `IHttpForwarder`, Swagger/OpenAPI, `/health/live`, `/health/ready`, `/metrics` e `/_internal/*`.

## Regras do *Hot Path*
1. Zero leituras síncronas no MongoDB ou chamadas síncronas ao Keycloak durante requisições.
2. Zero escrita em disco no *hot path*.
3. Payload tratado como stream/buffer bruto sem desserialização JSON/XML.
4. Orçamento de alocação validado via `GC.GetAllocatedBytesForCurrentThread()` nos testes unitários.

## Execução Isolada

```bash
dotnet build Gateway.slnx
dotnet test Gateway.UnitTests/Gateway.UnitTests.csproj
dotnet run --project Gateway.Api/Gateway.Api.csproj
```
