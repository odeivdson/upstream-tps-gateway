# Client Load Simulator (`src/app-client`)

**NestJS (TypeScript)** simulator generating concurrent traffic across multiple prioritized services (`P1..Pn`) and uncategorized routes (`default`), authenticating with Keycloak via `client_credentials` and applying **exponential backoff + jitter retries** on `HTTP 429`.

## Responsibilities
- Acquire and cache Keycloak JWTs (`svc-payments-client`, `svc-orders-client`, `svc-customers-client`).
- Generate configurable concurrent load profiles with bounded in-flight concurrency.
- Respect the `Retry-After` header returned by the gateway on `429 Too Many Requests`.

## Standalone Execution

```bash
cd src/app-client
npm install
npm run build
npm start
```
