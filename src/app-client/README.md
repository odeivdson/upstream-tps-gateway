# Client Load Simulator (`src/app-client`)

**NestJS (TypeScript)** simulator generating concurrent traffic across prioritized services (`P1..Pn`) and uncategorized routes (`default`), authenticating with Keycloak via `client_credentials` and applying **exponential backoff + jitter retries** on `HTTP 429`.

## Responsibilities
- Acquire and cache Keycloak JWTs (`svc-payments-client`, `svc-orders-client`, `svc-customers-client`).
- Generate configurable concurrent load profiles with bounded in-flight concurrency.
- Respect `Retry-After` headers returned by the gateway on `429 Too Many Requests`.

## Required Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `GATEWAY_BASE_URL` | `http://localhost:5000` | Target gateway URL |
| `KEYCLOAK_TOKEN_URL` | `http://localhost:8080/realms/gateway-realm/protocol/openid-connect/token` | Keycloak token endpoint |
| `PAYMENTS_CLIENT_SECRET` | *(required)* | Client secret for `svc-payments-client` |
| `ORDERS_CLIENT_SECRET` | *(required)* | Client secret for `svc-orders-client` |
| `CUSTOMERS_CLIENT_SECRET` | *(required)* | Client secret for `svc-customers-client` |

## Standalone Execution

```bash
cd src/app-client
npm ci --ignore-scripts
npm run build
npm start
```
