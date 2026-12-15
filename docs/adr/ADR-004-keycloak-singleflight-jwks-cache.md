# ADR-004: Autenticação de Entrada via JWT Keycloak com Cache JWKS em Memória e Refresh Single-Flight

- **Status:** Aceito
- **Contexto:** Chamar o endpoint de introspecção do Keycloak a cada requisição adicionaria latência de rede e ponto único de falha no *hot path*.
- **Decisão:** Clientes obtêm JWTs via `grant_type=client_credentials` (com `Audience Protocol Mapper` emitindo `aud`). O gateway valida assinatura e claims (`iss`, `aud`, `exp`, `nbf`, `azp`) localmente contra o conjunto JWKS em memória (`Volatile.Read` / `Interlocked.Exchange`), com refresh *single-flight* (`Interlocked.CompareExchange`) periódico ou sob demanda quando surgir um `kid` desconhecido.
- **Consequências:** Validação em microssegundos sem dependência síncrona do Keycloak no *hot path*; se o Keycloak oscilar durante renovação, o JWKS válido anterior permanece ativo.
