# Suíte de Testes E2E (`tests/e2e`)

Suíte automatizada em **C# (.NET 10)** utilizando **xUnit** e **NBomber** para validação determinística, mutação dinâmica no MongoDB, injeção de falhas e carga sustentada (`p50`/`p95`/`p99`).

## Matriz de Cenários E2E
1. **Teto Global de 25 TPS e Empréstimo até 100%:** Garante que o `fornecedor` nunca aceita `> 25 req / 1.000 ms`.
2. **Desempate FIFO e Devolução Automática:** Disputa entre mesma prioridade e recuperação imediata ao retorno de serviço prioritário.
3. **Lane `default`, Autorização e Repasse Transparente:** Fallback `default`, `403` por `allowedClientIds`, sanitização de headers e espelhamento de `200`/`404`/`429`.
4. **Auth Keycloak + Cache JWKS:** `401` sem consumir cota, validação local e refresh *single-flight* em `kid` novo.
5. **Mutação Dinâmica, Modo Shadow, Kill-Switch e Config Inválida:** Convergência sem degradação de `p99`, `503 lane_disabled`, `would_rate_limit` e rejeição com `lastValidationError`.
6. **Resiliência (Redis, MongoDB, Fornecedor e AIMD):** Circuit breaker lock-free, limitador circular local, *cooldown* anti-*split-brain*, `502`/`504` e backoff AIMD.
7. **Observabilidade Online:** `gw:status:global`, `gw:status:lanes`, `/metrics`, `/health/live`, `/health/ready` e `/_internal/snapshot`.

## Execução

```bash
dotnet test Gateway.E2E.Tests/Gateway.E2E.Tests.csproj --verbosity normal
```
