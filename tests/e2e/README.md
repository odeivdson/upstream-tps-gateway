# E2E Test Suite (`tests/e2e`)

Automated **C# (.NET 10)** test suite using **xUnit** and **NBomber** for deterministic assertions, dynamic MongoDB mutations, fault injection, and sustained load validation (`p50`/`p95`/`p99`).

## E2E Scenario Matrix
1. **Global 25 TPS Ceiling & 100% Idle Borrowing:** Verifies `fornecedor` never accepts `> 25 req / 1,000 ms`.
2. **FIFO Tie-Breaking & Automatic Reclamation:** Same-priority contention and immediate quota reclamation when a higher-priority owner returns.
3. **`default` Lane, Lane Auth (`403`), Operational Guard (`405`), & Transparent Passthrough:** Fallback to `default`, `403` on `allowedClientIds`, and faithful passthrough of `200`/`404`/`429`.
4. **Keycloak Auth & In-Memory JWKS Cache:** `401` without consuming TPS quota and local JWT validation.
5. **Dynamic PM Mutation, Shadow Mode, Kill-Switch, & Invalid Config:** Sustained NBomber load (`p99` stability), `503 lane_disabled`, `would_rate_limit`, and invalid config rejection preserving the previous snapshot + `lastValidationError`.
6. **Resilience (Redis Outage, MongoDB Outage, & Upstream AIMD):** Lock-free circuit breaker, local circular limiter (`<= 25 TPS`), snapshot continuity during MongoDB outage, and AIMD backoff on unexpected `429`.
7. **Online Observability:** `gw:status:global`, `gw:status:lanes`, `/metrics`, `/health/live`, `/health/ready`, and `/_internal/snapshot`.

## Execution

Start the ecosystem with `.env` and the E2E localhost port overlay first (exposes Redis `6379`, MongoDB `27017`, and Fornecedor `3001` on `127.0.0.1`):

```bash
# From repository root
cp .env.example .env
docker compose -f docker-compose.yml -f docker-compose.e2e.yml up --build -d
dotnet test tests/e2e/Gateway.E2E.Tests/Gateway.E2E.Tests.csproj --verbosity normal
```

`GatewayE2EFixture` automatically loads `.env` from the repository root, connects with MongoDB/Redis authentication, routes `/_internal/*` and `/metrics` to `MANAGEMENT_PORT` (`http://localhost:9090`), and runs NBomber sustained load for `15s` (with `5s` reporting intervals, real payload byte sizes, and HTTP status breakdowns).
