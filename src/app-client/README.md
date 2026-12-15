# Simulador de Clientes (`src/app-client`)

Simulador em **NestJS (TypeScript)** que gera carga concorrente para múltiplos serviços (`P1..Pn`) e rotas não categorizadas (`default`), autenticando-se no Keycloak via `client_credentials` e aplicando **retentativa com backoff exponencial + jitter** em respostas `HTTP 429`.

## Responsabilidades
- Obter e reutilizar tokens JWT do Keycloak (`svc-payments-client`, `svc-orders-client`, `svc-customers-client`).
- Disparar perfis de carga configuráveis (rajadas, disputa de mesma prioridade, retorno de serviço prioritário).
- Respeitar o header `Retry-After` devolvido pelo gateway ao receber `429 Too Many Requests`.

## Execução Isolada

```bash
cd src/app-client
npm install
npm run build
npm start
```
