# TPS Control Gateway (`src/gateway`)

Implemented in **.NET 10 (standard JIT)** following **Hexagonal Architecture (Ports & Adapters)** with `ControllerBase`, Swagger (Development only), raw stream proxying via `Yarp.ReverseProxy` (`IHttpForwarder`), and isolated public (`8080`) / management (`9090`) ports.

## Layer Structure

- **`Gateway.Domain`**: Zero external dependencies (`GatewaySnapshot`, `LaneConfig`, `UpstreamConfig`, `QuotaDecision`, `RouteMatcher`, `SnapshotValidator`, `UpstreamIpGuard`, `LocalQuotaCalculator`).
- **`Gateway.Application`**: Ports (`ITokenValidator`, `IRateLimiter`, `ISnapshotProvider`, `IConfigMutationStore`, `IUpstreamAuthProvider`, `IAimdController`, `IReplicaDiscovery`, `IGatewayTelemetry`).
- **`Gateway.Infrastructure`**: Redis Lua `EVALSHA` with `{upstreamId}` hash tags, `ResilientRateLimiter`, `LockFreeCircuitBreaker`, `FastCircularWindowLimiter`, `RedisClusterAimdController`, `UpstreamCircuitBreakerRegistry`, `PriorityWaitQueue`, `PriorityBulkheadInvoker`, `InboundJwtAuthValidator`, `UpstreamAuthProviders`, `MongoConfigSyncWorker` (+ Pub/Sub), `MongoConfigMutationStore`, `GatewayTelemetry`, and `RedisStatusPublisher`.
- **`Gateway.Api`**: Catch-all proxy (`GatewayProxyController`), Control-Plane (`InternalConfigController`), Diagnostics (`InternalDiagnosticsController`), `HealthController`, dedicated `MANAGEMENT_PORT=9090` isolation, OpenTelemetry Prometheus + W3C/OTLP tracing, and built-in `--healthcheck` mode.
- **`Gateway.UnitTests`**: xUnit unit test suite (including `GC.GetAllocatedBytesForCurrentThread()` hot-path allocation assertions).
- **`Gateway.IntegrationTests`**: Real **Testcontainers** suite (`redis:7-alpine` + `mongo:7`) validating Lua scripts, CAS/history/rollback, cluster AIMD, and status publishing.

## Standalone Execution

```bash
dotnet build Gateway.slnx --configuration Release
dotnet test Gateway.UnitTests/Gateway.UnitTests.csproj --configuration Release --no-build
dotnet test Gateway.IntegrationTests/Gateway.IntegrationTests.csproj --configuration Release --no-build
```

For full architecture invariants and environment details, see [../../AGENTS.md](../../AGENTS.md) and [../../docs/architecture.md](../../docs/architecture.md).
