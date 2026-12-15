# ADR-002: Atomic Sliding Window in Redis Lua (25 TPS, 100% Borrow, FIFO, and Automatic Reclamation)

- **Status:** Accepted
- **Context:** Multiple gateway replicas share a strict 25 TPS global ceiling on the external provider, requiring elastic borrowing of idle capacity without violating lane priorities or exceeding the global limit.
- **Decision:** Execute all admission logic inside an atomic Redis Lua script (`EVALSHA`) using Redis server `TIME` and a `1,000 ms` sliding window with short key TTLs (`3s`).
- **Alternatives Considered:**
  - *Multi-key distributed token bucket without Lua:* Prone to read-modify-write race conditions across replicas.
  - *Explicit "active borrow" state with manual return:* Prone to quota leaks when callers disconnect or fail.
- **Consequences:** Deterministic FIFO tie-breaking at the instant of atomic Lua execution and automatic capacity reclamation as borrowed slots expire within `1,000 ms`.
