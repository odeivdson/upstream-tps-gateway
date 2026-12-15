# TPS Control Gateway (`src/gateway`)

Implemented in **.NET 10 (standard JIT, no Native AOT)** following **Hexagonal Architecture (Ports & Adapters)** with `ControllerBase` + Swagger and raw stream proxying via `Yarp.ReverseProxy` (`IHttpForwarder`).

## Layer Structure

- **`Gateway.Domain`**: Pure domain rules (snapshot models, `SnapshotValidator`, `RouteMatcher`, `LocalQuotaCalculator`, quota decisions). Zero external dependencies.
- **`Gateway.Application`**: Use cases and ports (`IRateLimiter`, `ISnapshotProvider`, `ITokenValidator`, `IUpstreamAuthProvider`, `IAimdController`, `IReplicaDiscovery`, `IGatewayTelemetry`).
- **`Gateway.Infrastructure`**: Concrete adapters (Redis Lua `EVALSHA`, `MongoConfigSyncWorker`, `LockFreeCircuitBreaker`, `FastCircularWindowLimiter`, `AimdCeilingController`, `InboundJwtAuthValidator` with single-flight JWKS cache, `RedisStatusPublisher`, `GatewayTelemetry`).
- **`Gateway.Api`**: Catch-all `ControllerBase` + YARP `IHttpForwarder`, Swagger/OpenAPI, `/health/live`, `/health/ready`, `/metrics`, and `/_internal/*`.
- **`Gateway.UnitTests`**: xUnit unit test suite including `GC.GetAllocatedBytesForCurrentThread()` hot-path allocation assertions.

## Hot Path Rules
1. Zero synchronous MongoDB or Keycloak calls during request processing.
2. Zero disk writes in the hot path.
3. Payloads forwarded as raw streams/buffers without JSON/XML deserialization.
4. Allocation budgets verified via `GC.GetAllocatedBytesForCurrentThread()` in unit tests.

## Standalone Execution

```bash
dotnet build Gateway.slnx
dotnet test Gateway.UnitTests/Gateway.UnitTests.csproj
dotnet run --project Gateway.Api/Gateway.Api.csproj
```
