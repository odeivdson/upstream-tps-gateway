# ADR-003: Circuit Breaker Lock-Free, Limitador Circular Local e Proteção Anti-Split-Brain

- **Status:** Aceito
- **Contexto:** Se o Redis ficar lento ou indisponível, o gateway não pode travar threads esperando timeout longo nem liberar tráfego ilimitado ao fornecedor. Na volta do Redis, o saldo residual dos limitadores locais não pode se somar à janela zerada do Redis.
- **Decisão:**
  - `LockFreeCircuitBreaker` usando exclusivamente `Volatile`/`Interlocked` e `Environment.TickCount64`, com timeout curto de Redis (`15–30 ms`), probe único em `HalfOpen` via `CompareExchange` e *cooldown* de `1.000 ms` na transição `HalfOpen -> Closed`.
  - `FastCircularWindowLimiter` com `long[]` pré-alocado (`Stopwatch.GetTimestamp()`), saída rápida sem *spin* e janela fracionada para evitar *starvation* quando `lanes > instanceMaxTps`.
  - Descoberta dinâmica de `replicaCount` via heartbeats no Redis com fallback para `GATEWAY_REPLICA_COUNT`.
- **Consequências:** Zero alocação e zero contenção de locks durante falhas do Redis, garantindo proteção contínua do teto de 25 TPS no fornecedor.
