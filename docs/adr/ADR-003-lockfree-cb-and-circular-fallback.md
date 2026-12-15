# ADR-003: Lock-Free Circuit Breaker, Local Circular Limiter, and Anti-Split-Brain Protection

- **Status:** Accepted
- **Context:** If Redis becomes slow or unavailable, the gateway must neither block request threads on long timeouts nor allow unbounded traffic to hit the upstream provider. Upon Redis recovery, residual local limiter allowances must not stack on top of an empty Redis window.
- **Decision:**
  - `LockFreeCircuitBreaker` built exclusively with `Volatile`/`Interlocked` and `Environment.TickCount64`, short Redis timeouts (`15–30 ms`), single-probe `HalfOpen` via `CompareExchange`, and a `1,000 ms` anti-split-brain cooldown on `HalfOpen -> Closed`.
  - `FastCircularWindowLimiter` backed by a pre-allocated `long[]` (`Stopwatch.GetTimestamp()`), fast-fail without spin, and fractional overflow windows to prevent starvation when `lanes > instanceMaxTps`, bounded by an instance-level global limiter.
  - Dynamic `replicaCount` discovery via Redis heartbeats with fallback to `GATEWAY_REPLICA_COUNT`.
- **Consequences:** Zero allocation and zero lock contention during Redis outages, continuously protecting the 25 TPS upstream ceiling.
