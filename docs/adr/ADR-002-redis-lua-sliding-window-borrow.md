# ADR-002: Janela Deslizante Atômica em Redis Lua (25 TPS, Empréstimo 100%, FIFO e Devolução Automática)

- **Status:** Aceito
- **Contexto:** Múltiplas réplicas do gateway compartilham um teto global estrito de 25 TPS no fornecedor externo, exigindo empréstimo dinâmico de capacidade ociosa sem violar prioridades nem exceder o teto.
- **Decisão:** Executar toda a lógica de admissão em um script Lua atômico (`EVALSHA`) no Redis usando `TIME` do próprio servidor Redis e janela deslizante de `1.000 ms` com TTL curto (`2–5s`).
- **Alternativas Consideradas:**
  - *Token Bucket distribuído em múltiplas chaves sem Lua:* Sujeito a *race conditions* entre leitura e incremento entre réplicas.
  - *Estado explícito de "empréstimo ativo" com devolução manual:* Propenso a vazamento de cota se um cliente falhar.
- **Consequências:** Desempate determinístico FIFO no instante da execução atômica do Lua e devolução automática natural conforme os slots emprestados expiram dentro de `1.000 ms`.
