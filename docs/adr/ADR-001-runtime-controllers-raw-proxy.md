# ADR-001: .NET 10 JIT with ControllerBase + Swagger and Raw Stream Proxy via YARP (`IHttpForwarder`)

- **Status:** Accepted
- **Context:** The gateway requires predictable latency, minimal hot-path allocations, full corporate Swagger/OpenAPI compatibility (`ControllerBase`), and transparent forwarding of arbitrary payloads (JSON/XML/binary) without deserialization.
- **Decision:** Adopt **.NET 10 (standard JIT, without Native AOT)** using `ControllerBase` + `Swashbuckle` and forwarding via `Yarp.ReverseProxy` (`IHttpForwarder`) over `SocketsHttpHandler` (`AllowAutoRedirect = false`, `AutomaticDecompression = None`).
- **Alternatives Considered:**
  - *Native AOT + Minimal APIs:* Increases reflection complexity for corporate drivers (MongoDB/OpenTelemetry/Swagger) without meaningful benefit for 25–1000+ TPS.
  - *Manual HttpClient with body buffering:* Introduces extra `byte[]`/string allocations and risk of accidental payload deserialization.
- **Consequences:** High throughput with zero payload deserialization and native Swagger documentation.
