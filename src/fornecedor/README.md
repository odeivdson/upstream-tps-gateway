# External Provider Simulator (`src/fornecedor`)

Minimalist **NestJS (TypeScript)** simulator representing the external upstream provider (`provider-service`) with a strict global **25 TPS** ceiling over a `1,000 ms` sliding window.

## Responsibilities
- Enforce an exact sliding window of `UPSTREAM_MAX_TPS` (default `25`) over `WINDOW_MS` (default `1000`).
- Return `HTTP 429 Too Many Requests` (with `Retry-After` and `X-RateLimit-Remaining: 0`) whenever any `1,000 ms` window exceeds 25 requests.
- Return `200 OK` for known routes (`/api/v1/payments`, `/api/v1/orders`, `/api/v1/customers`, `/api/v1/notifications`) and `404 Not Found` for unknown routes.
- Expose `/metrics` (and `POST /metrics/reset`) outside the TPS window to prove in E2E tests that `maxObservedWindowCount <= 25`.

## Standalone Execution

```bash
cd src/fornecedor
npm ci --ignore-scripts
npm run build
npm start
```

## Environment Variables
| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `3001` | HTTP listening port |
| `UPSTREAM_MAX_TPS` | `25` | Strict global TPS ceiling per window |
| `WINDOW_MS` | `1000` | Sliding window duration in milliseconds |
