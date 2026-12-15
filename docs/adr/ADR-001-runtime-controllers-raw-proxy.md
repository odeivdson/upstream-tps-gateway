# ADR-001: .NET 10 JIT com ControllerBase + Swagger e Proxy Bruto via YARP (`IHttpForwarder`)

- **Status:** Aceito
- **Contexto:** O gateway precisa de latência previsível, baixa alocação no *hot path*, compatibilidade total com Swagger/OpenAPI no padrão corporativo (`ControllerBase`) e repasse transparente de payloads arbitrários (JSON/XML/binário) sem desserialização.
- **Decisão:** Adotar **.NET 10 (JIT padrão, sem Native AOT)** utilizando `ControllerBase` + `Swashbuckle` e encaminhamento via `Yarp.ReverseProxy` (`IHttpForwarder`) sobre `SocketsHttpHandler` (`AllowAutoRedirect = false`, `AutomaticDecompression = None`).
- **Alternativas Consideradas:**
  - *Native AOT + Minimal APIs:* Aumenta complexidade de reflexão para drivers corporativos (MongoDB/OpenTelemetry/Swagger) sem ganho necessário para 25–1000+ TPS.
  - *HttpClient manual com leitura de body:* Gera alocações extras em `byte[]`/strings e risco de desserialização acidental.
- **Consequências:** Throughput elevado com zero desserialização de payload e documentação Swagger nativa.
