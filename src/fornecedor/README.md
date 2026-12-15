# Simulador do Fornecedor Externo (`src/fornecedor`)

Simulador minimalista em **NestJS (TypeScript)** que representa o fornecedor externo (`provider-service`) com limite global estrito de **25 TPS** em janela deslizante de `1.000 ms`.

## Responsabilidades
- Aplicar janela deslizante exata de `UPSTREAM_MAX_TPS` (padrão `25`) sobre `WINDOW_MS` (padrão `1000`).
- Retornar `HTTP 429 Too Many Requests` (com `Retry-After` e `X-RateLimit-Remaining: 0`) caso qualquer janela de `1.000 ms` receba mais de 25 requisições.
- Retornar `200 OK` para rotas conhecidas (`/api/v1/payments`, `/api/v1/orders`, `/api/v1/customers`, `/api/v1/notifications`) e `404 Not Found` para rotas desconhecidas.
- Expor `/metrics` (e `POST /metrics/reset`) fora da janela de TPS para comprovar nos testes E2E que `maxObservedWindowCount <= 25`.

## Execução Isolada

```bash
cd src/fornecedor
npm install
npm run build
npm start
```

## Variáveis de Ambiente
| Variável | Padrão | Descrição |
| :--- | :--- | :--- |
| `PORT` | `3001` | Porta HTTP do simulador |
| `UPSTREAM_MAX_TPS` | `25` | Teto global estrito por janela |
| `WINDOW_MS` | `1000` | Tamanho da janela deslizante em milissegundos |
