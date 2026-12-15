# ADR-004: Inbound Keycloak JWT Auth with In-Memory JWKS Cache and Single-Flight Refresh

- **Status:** Accepted
- **Context:** Calling Keycloak's token introspection endpoint on every request would add network latency and a single point of failure to the hot path.
- **Decision:** Callers obtain JWTs via `grant_type=client_credentials` (with an `Audience Protocol Mapper` emitting `aud`). The gateway validates signatures and claims (`iss`, `aud`, `exp`, `nbf`, `azp`) locally against an in-memory JWKS snapshot (`Volatile.Read` / `Interlocked.Exchange`), with single-flight refresh (`Interlocked.CompareExchange`) on a schedule or on-demand (cooldown-protected) when encountering an unknown `kid`.
- **Consequences:** Sub-millisecond local validation with zero synchronous Keycloak dependency on the hot path; if Keycloak flickers during refresh, the previous valid JWKS remains active.
