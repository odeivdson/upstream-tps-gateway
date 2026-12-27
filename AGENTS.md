# upstream-tps-gateway — Agent Instructions

## Architecture Overview
Hexagonal `.NET 10` API gateway enforcing strict upstream TPS ceilings (`25 TPS` default) with priority-aware idle capacity borrowing, Redis Lua atomic sliding windows, lock-free local fallback, Keycloak JWKS authentication, dynamic MongoDB configuration with Redis Pub/Sub invalidation, and YARP raw forwarding.

- `src/gateway/Gateway.Domain/` — Zero-dependency domain models (`GatewaySnapshot`, `LaneConfig`, `UpstreamConfig`, `QuotaDecision`), `RouteMatcher`, `SnapshotValidator`, `LocalQuotaCalculator`.
- `src/gateway/Gateway.Application/` — Hexagonal ports (`ITokenValidator`, `IRateLimiter`, `ISnapshotProvider`, `IConfigMutationStore`, `IUpstreamAuthProvider`, `IAimdController`, `IReplicaDiscovery`, `IGatewayTelemetry`).
- `src/gateway/Gateway.Infrastructure/` — Redis Lua limiter (`tps_sliding_window.lua`), `ResilientRateLimiter`, `LockFreeCircuitBreaker`, `AimdCeilingController`, `RedisClusterAimdController`, `UpstreamCircuitBreakerRegistry`, `PriorityWaitQueue`, `PriorityBulkheadInvoker`, `InboundJwtAuthValidator`, `UpstreamAuthProviders`, `MongoConfigSyncWorker` (+ Pub/Sub subscriber), `MongoConfigMutationStore`, `GatewayTelemetry`, `RedisStatusPublisher`.
- `src/gateway/Gateway.Api/` — ASP.NET Core host, `GatewayProxyController`, `InternalConfigController`, `InternalDiagnosticsController`, `HealthController`, dedicated `/metrics` management port (`MANAGEMENT_PORT=9090`), OpenTelemetry metrics + W3C/OTLP tracing, built-in `--healthcheck` mode.
- `src/fornecedor/` & `src/app-client/` — Node.js 22 / NestJS 10 simulators.
- `deploy/prometheus/` & `deploy/grafana/` — Prometheus scrape/alert rules and Grafana dashboard.

## Verified Commands
- Build .NET solution: `dotnet build src/gateway/Gateway.slnx --configuration Release`
- Run unit tests with coverage: `dotnet test src/gateway/Gateway.UnitTests/Gateway.UnitTests.csproj --configuration Release --no-build --collect:"XPlat Code Coverage" --results-directory ./coverage/unit`
- Run integration tests (requires Docker): `dotnet test src/gateway/Gateway.IntegrationTests/Gateway.IntegrationTests.csproj --configuration Release --no-build --collect:"XPlat Code Coverage" --results-directory ./coverage/integration`
- Enforce combined coverage gate (`>= 90%`): `python3 scripts/check-coverage.py 90 "coverage/**/coverage.cobertura.xml"`
- Check vulnerable .NET packages: `dotnet list src/gateway/Gateway.slnx package --vulnerable --include-transitive`
- Build simulators: `npm ci --ignore-scripts && npm run build` inside `src/fornecedor` and `src/app-client`
- Run E2E tests (requires running compose stack): `dotnet test tests/e2e/Gateway.E2E.Tests/Gateway.E2E.Tests.csproj`

## Key Invariants
- Never commit `.env` or plaintext credentials; use `.env.example` as reference.
- Keep `Gateway.Domain` free of external NuGet dependencies.
- Keep `GatewayProxyController` hot path non-blocking (`ValidateBearerHeaderAsync`, singleton `GatewayHttpTransformer`, no boxing).
- Always isolate `EnforcementMode.Shadow` from `gw:{upstreamId}:win:global` and AIMD feedback.
- Maintain `sum(lanes[].baseTps) <= globalMaxTps - safetyMarginTps` (per upstream when `upstreams[]` is configured).
- Keep `/metrics` isolated on `MANAGEMENT_PORT` (`9090`) and `/health/ready` as the Docker Compose dependency healthcheck.
- Maintain combined line coverage `>= 90%` across `Gateway.UnitTests` and `Gateway.IntegrationTests`.
