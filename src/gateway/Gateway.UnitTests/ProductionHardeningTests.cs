using System.IdentityModel.Tokens.Jwt;
using System.Net;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Gateway.Api.Controllers;
using Gateway.Application.Ports;
using Gateway.Domain.Models;
using Gateway.Domain.Validation;
using Gateway.Infrastructure.Auth;
using Gateway.Infrastructure.Config;
using Gateway.Infrastructure.RateLimiting;
using Gateway.Infrastructure.Resilience;
using Gateway.Infrastructure.Telemetry;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.IdentityModel.Tokens;
using MongoDB.Bson;
using MongoDB.Driver;
using Yarp.ReverseProxy.Forwarder;

namespace Gateway.UnitTests;

public sealed class ProductionHardeningTests
{
    private sealed class FixedReplicaDiscovery(int count) : IReplicaDiscovery
    {
        public int GetActiveReplicaCount() => count;
    }

    private sealed class StubTokenValidator(TokenValidationOutcome outcome, bool initialized = true) : ITokenValidator
    {
        public bool IsInitialized => initialized;
        public TokenValidationOutcome ValidateBearerHeader(ReadOnlySpan<char> authorizationHeader) => outcome;
    }

    private sealed class StubSnapshotProvider(GatewaySnapshot? snapshot) : ISnapshotProvider
    {
        public GatewaySnapshot? GetCurrentSnapshot() => snapshot;
        public long ActiveConfigVersion => snapshot?.ConfigVersion ?? 0;
        public long? LastRejectedVersion => null;
        public string? LastValidationError => null;
        public bool IsInitialized => snapshot is not null;
    }

    private sealed class StubRateLimiter(QuotaDecision decision) : IRateLimiter
    {
        public ValueTask<QuotaDecision> TryAcquireAsync(GatewaySnapshot snapshot, LaneConfig lane, CancellationToken cancellationToken, string? clientId = null) =>
            ValueTask.FromResult(decision);
    }

    private sealed class StubForwarder(ForwarderError errorToReturn = ForwarderError.None) : IHttpForwarder
    {
        public string? LastDestinationPrefix { get; private set; }

        public ValueTask<ForwarderError> SendAsync(
            HttpContext context,
            string destinationPrefix,
            HttpMessageInvoker httpClient,
            ForwarderRequestConfig requestConfig,
            HttpTransformer transformer,
            CancellationToken cancellationToken)
        {
            LastDestinationPrefix = destinationPrefix;
            return ValueTask.FromResult(errorToReturn);
        }

        public ValueTask<ForwarderError> SendAsync(
            HttpContext context,
            string destinationPrefix,
            HttpMessageInvoker httpClient,
            ForwarderRequestConfig requestConfig,
            HttpTransformer transformer)
        {
            LastDestinationPrefix = destinationPrefix;
            return ValueTask.FromResult(errorToReturn);
        }
    }

    private sealed class MockHttpMessageHandler(Func<HttpRequestMessage, HttpResponseMessage> handler) : HttpMessageHandler
    {
        public int CallCount { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            CallCount++;
            return Task.FromResult(handler(request));
        }
    }

    [Fact]
    public void SnapshotValidator_Should_Validate_MultiUpstream_And_MaxTpsPerClient()
    {
        var validRaw = new RawGatewayConfig(
            ConfigVersion: 1,
            ConfigHash: "h1",
            GlobalMaxTps: 25,
            SafetyMarginTps: 0,
            Lanes:
            [
                new RawLaneConfig("payments", 10, 1, true, "enforce", ["svc-pay"],
                    [new RawRouteRule("POST", "/api/v1/payments")], UpstreamId: "acquirer-a", MaxTpsPerClient: 10),
                new RawLaneConfig("orders", 15, 2, true, "enforce", [],
                    [new RawRouteRule("*", "/api/v1/orders")], UpstreamId: "acquirer-b", MaxTpsPerClient: 5),
                new RawLaneConfig("default", 2, 999, true, "enforce", [], [], UpstreamId: "acquirer-b")
            ],
            Upstreams:
            [
                new RawUpstreamConfig("acquirer-a", "https://a.example.com/", 20, 2, "oauth2-a", 40, 60),
                new RawUpstreamConfig("acquirer-b", "https://b.example.com", 30, 0, "apikey-b", 30, 70)
            ]);

        var ok = SnapshotValidator.ValidateAndBuild(validRaw, DateTimeOffset.UtcNow);
        Assert.True(ok.IsValid);
        Assert.Equal(2, ok.Snapshot!.Upstreams.Count);
        Assert.Equal("https://a.example.com", ok.Snapshot.ResolveUpstream(ok.Snapshot.LanesById["payments"])!.BaseUrl);
        Assert.Equal(5, ok.Snapshot.LanesById["orders"].MaxTpsPerClient);

        // Unknown upstreamId
        var badRef = validRaw with
        {
            Lanes =
            [
                new RawLaneConfig("payments", 5, 1, true, "enforce", [], [], UpstreamId: "missing-up"),
                new RawLaneConfig("default", 2, 999, true, "enforce", [], [], UpstreamId: "acquirer-b")
            ]
        };
        Assert.False(SnapshotValidator.ValidateAndBuild(badRef, DateTimeOffset.UtcNow).IsValid);

        // Invalid baseUrl
        var badUrl = validRaw with
        {
            Upstreams = [new RawUpstreamConfig("acquirer-a", "ftp://bad", 20), new RawUpstreamConfig("acquirer-b", "https://b.example.com", 30)]
        };
        Assert.False(SnapshotValidator.ValidateAndBuild(badUrl, DateTimeOffset.UtcNow).IsValid);

        // Duplicate upstreamId
        var dupUp = validRaw with
        {
            Upstreams = [new RawUpstreamConfig("acquirer-a", "https://a.example.com", 20), new RawUpstreamConfig("acquirer-a", "https://b.example.com", 30)]
        };
        Assert.False(SnapshotValidator.ValidateAndBuild(dupUp, DateTimeOffset.UtcNow).IsValid);

        // Sum exceeds per-upstream ceiling
        var overCap = validRaw with
        {
            Upstreams = [new RawUpstreamConfig("acquirer-a", "https://a.example.com", 8, 0), new RawUpstreamConfig("acquirer-b", "https://b.example.com", 30)]
        };
        Assert.False(SnapshotValidator.ValidateAndBuild(overCap, DateTimeOffset.UtcNow).IsValid);

        // Allowed host & SSRF checks
        var allowedHosts = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "a.example.com" };
        Assert.False(SnapshotValidator.ValidateAndBuild(validRaw, DateTimeOffset.UtcNow, requireHttpsUpstreams: true, allowedUpstreamHosts: allowedHosts).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(
            validRaw with { Upstreams = [new RawUpstreamConfig("acquirer-a", "http://a.example.com", 20), new RawUpstreamConfig("acquirer-b", "https://b.example.com", 30)] },
            DateTimeOffset.UtcNow, requireHttpsUpstreams: true).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(
            validRaw with { Upstreams = [new RawUpstreamConfig("acquirer-a", "https://169.254.169.254", 20), new RawUpstreamConfig("acquirer-b", "https://b.example.com", 30)] },
            DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(
            validRaw with { Upstreams = [new RawUpstreamConfig("acquirer-a", "https://a.example.com?evil=1", 20), new RawUpstreamConfig("acquirer-b", "https://b.example.com", 30)] },
            DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(
            validRaw with { Lanes = [new RawLaneConfig("bad:lane", 1, 1, true, "enforce", [], []), new RawLaneConfig("default", 1, 999, true, "enforce", [], [])] },
            DateTimeOffset.UtcNow).IsValid);

        // Invalid maxTpsPerClient
        var badMtpc = validRaw with
        {
            Lanes =
            [
                new RawLaneConfig("payments", 5, 1, true, "enforce", [], [], UpstreamId: "acquirer-a", MaxTpsPerClient: 0),
                new RawLaneConfig("default", 2, 999, true, "enforce", [], [], UpstreamId: "acquirer-b")
            ]
        };
        Assert.False(SnapshotValidator.ValidateAndBuild(badMtpc, DateTimeOffset.UtcNow).IsValid);
    }

    [Fact]
    public void UpstreamCircuitBreakerRegistry_Should_Open_On_5xx_And_Isolate_Upstreams()
    {
        var registry = new UpstreamCircuitBreakerRegistry(failureThreshold: 2, openDurationMs: 5000, cooldownMs: 500);

        Assert.True(registry.TryEnter("partner-a", out var p1));
        registry.RecordStatus("partner-a", 502, p1);
        Assert.True(registry.TryEnter("partner-a", out var p2));
        registry.RecordStatus("partner-a", 503, p2);

        // partner-a is Open, partner-b remains Closed
        Assert.False(registry.TryEnter("partner-a", out _));
        Assert.True(registry.TryEnter("partner-b", out var pb));
        registry.RecordStatus("partner-b", 200, pb);

        var states = registry.GetStates();
        Assert.Equal("Open", states["partner-a"]);
        Assert.Equal("Closed", states["partner-b"]);

        registry.RecordTransportFailure("partner-b", false);
        registry.ReleaseProbe("partner-b");
    }

    [Fact]
    public void PriorityBulkheadInvoker_Should_Separate_High_And_Normal_Pools()
    {
        using var bulkhead = new PriorityBulkheadInvoker(defaultHighPriorityConnections: 10, defaultNormalPriorityConnections: 20);
        var p1 = new LaneConfig("payments", 8, 1, true, EnforcementMode.Enforce, new HashSet<string>(), [], "partner-a");
        var p3 = new LaneConfig("customers", 5, 3, true, EnforcementMode.Enforce, new HashSet<string>(), [], "partner-a");
        var up = new UpstreamConfig("partner-a", "https://a.example.com", 20, 0, MaxConnectionsHighPriority: 10, MaxConnectionsNormalPriority: 20);

        var invHigh = bulkhead.GetInvoker(p1, up);
        var invNormal = bulkhead.GetInvoker(p3, up);

        Assert.NotSame(invHigh, invNormal);
        Assert.Same(invHigh, bulkhead.GetInvoker(p1, up));
        Assert.Equal(2, bulkhead.GetAllocatedPoolCount());
    }

    [Fact]
    public async Task UpstreamAuthProviders_Should_Apply_ApiKey_OAuth2_And_Route_By_Profile()
    {
        var apiKeyProvider = new ApiKeyUpstreamAuthProvider("X-Partner-Key", "secret-key");
        var lane = new LaneConfig("payments", 8, 1, true, EnforcementMode.Enforce, new HashSet<string>(), [], "partner-a");
        var req1 = new HttpRequestMessage(HttpMethod.Get, "https://a.example.com/test");
        apiKeyProvider.ApplyOutboundAuth(req1, lane);
        Assert.Equal("secret-key", req1.Headers.GetValues("X-Partner-Key").First());

        var mockHandler = new MockHttpMessageHandler(_ => new HttpResponseMessage(HttpStatusCode.OK)
        {
            Content = new StringContent(JsonSerializer.Serialize(new { access_token = "tok-abc", expires_in = 300 }), Encoding.UTF8, "application/json")
        });
        using var oauth2 = new OAuth2ClientCredentialsAuthProvider(
            new HttpClient(mockHandler),
            new OAuth2UpstreamAuthOptions("https://idp.example.com/token", "cid", "csec", "read"));

        var req2 = new HttpRequestMessage(HttpMethod.Get, "https://b.example.com/test");
        var upB = new UpstreamConfig("partner-b", "https://b.example.com", 20, 0, AuthProfile: "oauth2-b");
        await oauth2.ApplyOutboundAuthAsync(req2, lane, upB);
        await oauth2.ApplyOutboundAuthAsync(req2, lane, upB);
        Assert.Equal("Bearer tok-abc", req2.Headers.Authorization!.ToString());
        Assert.Equal(1, mockHandler.CallCount); // cached

        var router = new UpstreamAuthProviderRouter(new NoOpUpstreamAuthProvider());
        router.RegisterProfile("oauth2-b", oauth2);
        var req3 = new HttpRequestMessage(HttpMethod.Get, "https://b.example.com/test");
        await router.ApplyOutboundAuthAsync(req3, lane, upB);
        Assert.Equal("Bearer tok-abc", req3.Headers.Authorization!.ToString());

        Assert.Null(MtlsCertificateLoader.LoadFromPath(null, null));
    }

    [Fact]
    public async Task InboundJwtAuthValidator_ValidateBearerHeaderAsync_Should_Validate_And_Cache()
    {
        var rsa = RSA.Create(2048);
        var key = new RsaSecurityKey(rsa) { KeyId = "kid-async" };
        var jwk = JsonWebKeyConverter.ConvertFromRSASecurityKey(key);
        jwk.KeyId = key.KeyId;
        var jwks = new JsonWebKeySet();
        jwks.Keys.Add(jwk);

        var options = new KeycloakAuthOptions(
            "http://keycloak:8080/realms/gateway-realm",
            "upstream-tps-gateway",
            "http://keycloak:8080/realms/gateway-realm/protocol/openid-connect/certs");
        var validator = new InboundJwtAuthValidator(new HttpClient(), options, NullLogger<InboundJwtAuthValidator>.Instance);

        var uninit = await validator.ValidateBearerHeaderAsync("Bearer anything");
        Assert.Equal("jwks_not_loaded", uninit.FailureReason);

        validator.SetJwksForTesting(jwks);

        var handler = new JwtSecurityTokenHandler();
        var jwt = handler.WriteToken(handler.CreateJwtSecurityToken(
            issuer: options.Issuer,
            audience: options.Audience,
            subject: new ClaimsIdentity([new Claim("azp", "svc-payments-client")]),
            notBefore: DateTime.UtcNow.AddMinutes(-1),
            expires: DateTime.UtcNow.AddMinutes(5),
            signingCredentials: new SigningCredentials(key, SecurityAlgorithms.RsaSha256)));

        var first = await validator.ValidateBearerHeaderAsync($"Bearer {jwt}");
        var second = await validator.ValidateBearerHeaderAsync($"Bearer {jwt}");
        Assert.True(first.IsValid);
        Assert.True(second.IsValid);
        Assert.Equal("svc-payments-client", second.ClientId);

        Assert.Equal("invalid_authorization_scheme", (await validator.ValidateBearerHeaderAsync("Basic abc")).FailureReason);
        Assert.Equal("empty_bearer_token", (await validator.ValidateBearerHeaderAsync("Bearer   ")).FailureReason);
        Assert.Equal("invalid_authorization_scheme", (await validator.ValidateBearerHeaderAsync("BearerFoo")).FailureReason);
    }

    [Fact]
    public void AimdCeilingController_Should_Isolate_Upstreams_And_Sync_Cluster_Reduction()
    {
        var aimd = new AimdCeilingController(recoverySuccessThreshold: 2, maxReductionTps: 8);
        aimd.RecordUpstreamStatus("partner-a", 429);
        Assert.Equal(2, aimd.GetReductionTps("partner-a"));
        Assert.Equal(0, aimd.GetReductionTps("partner-b"));

        aimd.ApplyClusterReduction("partner-b", 4);
        Assert.Equal(4, aimd.GetReductionTps("partner-b"));
        Assert.Equal(16, aimd.GetEffectiveGlobalMaxTps("partner-b", 20, 0));

        aimd.RecordUpstreamStatus("partner-b", 200);
        aimd.RecordUpstreamStatus("partner-b", 200);
        Assert.Equal(3, aimd.GetReductionTps("partner-b"));
    }

    [Fact]
    public async Task ResilientRateLimiter_Should_Enforce_Local_MaxTpsPerClient()
    {
        var raw = new RawGatewayConfig(
            1, "hc", 25, 0,
            [
                new RawLaneConfig("orders", 10, 2, true, "enforce", [], [], MaxTpsPerClient: 1),
                new RawLaneConfig("default", 2, 999, true, "enforce", [], [])
            ]);
        var snapshot = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow).Snapshot!;

        var cb = new LockFreeCircuitBreaker(failureThreshold: 1, openDurationMs: 60_000);
        cb.TryEnter(out var probe);
        cb.RecordFailure(probe);

        var limiter = new ResilientRateLimiter(
            new RedisLuaRateLimiter(null!),
            cb,
            new AimdCeilingController(),
            new FixedReplicaDiscovery(1),
            new BasicGatewayTelemetry());

        var orders = snapshot.LanesById["orders"];
        var a1 = await limiter.TryAcquireAsync(snapshot, orders, CancellationToken.None, "client-a");
        var a2 = await limiter.TryAcquireAsync(snapshot, orders, CancellationToken.None, "client-a");
        var b1 = await limiter.TryAcquireAsync(snapshot, orders, CancellationToken.None, "client-b");

        Assert.True(a1.IsAllowed);
        Assert.False(a2.IsAllowed);
        Assert.Equal(QuotaDecisionKind.DeniedClientQuota, a2.Kind);
        Assert.Equal("rate_limited_client_quota", a2.DecisionHeaderValue);
        Assert.True(b1.IsAllowed);
    }

    [Fact]
    public async Task GatewayProxyController_Should_Handle_MultiUpstream_OpenCb_QueueFull_And_ForwarderErrors()
    {
        var raw = new RawGatewayConfig(
            1, "h-mu", 25, 0,
            [
                new RawLaneConfig("payments", 10, 1, true, "enforce", ["svc-pay"],
                    [new RawRouteRule("POST", "/api/v1/payments")], UpstreamId: "partner-a"),
                new RawLaneConfig("default", 2, 999, true, "enforce", [], [], UpstreamId: "partner-a")
            ],
            Upstreams: [new RawUpstreamConfig("partner-a", "https://partner-a.example.com", 25)]);
        var snapshot = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow).Snapshot!;

        using var telemetry = new GatewayTelemetry(new LockFreeCircuitBreaker(), new AimdCeilingController());
        var queue = new PriorityWaitQueue(maxWaitMs: 50, maxQueueSize: 1, telemetry: telemetry);
        telemetry.AttachPriorityQueue(queue);

        var aimd = new AimdCeilingController();
        var transformer = new GatewayHttpTransformer(new NoOpUpstreamAuthProvider(), aimd, telemetry);
        var forwarder = new StubForwarder();
        var cbRegistry = new UpstreamCircuitBreakerRegistry(failureThreshold: 1, openDurationMs: 60_000, telemetry: telemetry);
        using var bulkhead = new PriorityBulkheadInvoker();

        // 1. Routes to named upstream baseUrl
        var ctxOk = new DefaultHttpContext();
        ctxOk.Request.Method = "POST";
        ctxOk.Request.Path = "/api/v1/payments";
        var ctrl = new GatewayProxyController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-pay", null)),
            new StubSnapshotProvider(snapshot),
            new StubRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 10, 0, "upstream_passthru")),
            telemetry, forwarder, new HttpMessageInvoker(new HttpClientHandler()), transformer,
            new GatewayProxyOptions("http://fallback:3001"), queue, bulkhead, cbRegistry)
        { ControllerContext = new ControllerContext { HttpContext = ctxOk } };

        await ctrl.ForwardAsync();
        Assert.Equal("https://partner-a.example.com", forwarder.LastDestinationPrefix);

        // 2. Forwarder 502 opens upstream CB -> next call returns 503 upstream_circuit_open
        var ctx502 = new DefaultHttpContext();
        ctx502.Request.Method = "POST";
        ctx502.Request.Path = "/api/v1/payments";
        var ctrl502 = new GatewayProxyController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-pay", null)),
            new StubSnapshotProvider(snapshot),
            new StubRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 10, 0, "upstream_passthru")),
            telemetry, new StubForwarder(ForwarderError.Request), new HttpMessageInvoker(new HttpClientHandler()), transformer,
            new GatewayProxyOptions("http://fallback:3001"), queue, bulkhead, cbRegistry)
        { ControllerContext = new ControllerContext { HttpContext = ctx502 } };

        await ctrl502.ForwardAsync();
        Assert.Equal(StatusCodes.Status502BadGateway, ctx502.Response.StatusCode);

        var ctxOpen = new DefaultHttpContext();
        ctxOpen.Request.Method = "POST";
        ctxOpen.Request.Path = "/api/v1/payments";
        ctrl.ControllerContext = new ControllerContext { HttpContext = ctxOpen };
        await ctrl.ForwardAsync();
        Assert.Equal(StatusCodes.Status503ServiceUnavailable, ctxOpen.Response.StatusCode);
        Assert.Equal("upstream_circuit_open", ctxOpen.Response.Headers["X-Gateway-Decision"].ToString());

        // 3. New metrics smoke check
        telemetry.RecordRedisEvalDuration("partner-a", 0.42, succeeded: true);
        telemetry.RecordRedisEvalDuration("partner-a", 25.0, succeeded: false);
        telemetry.RecordQueueWait("payments", 12.5, queueFull: false);
        telemetry.RecordQueueWait("payments", 0, queueFull: true);
        telemetry.RecordUpstreamCircuitState("partner-a", 1);
    }

    [Fact]
    public void MongoConfigSyncWorker_TryMapBsonToRaw_Should_Parse_Upstreams_And_ClientQuota()
    {
        var worker = new MongoConfigSyncWorker(
            new MongoClient("mongodb://127.0.0.1:27017"),
            new MongoConfigOptions("mongodb://127.0.0.1:27017", "gateway_db", "gateway_configs"),
            new BasicGatewayTelemetry(),
            NullLogger<MongoConfigSyncWorker>.Instance);

        var doc = new BsonDocument
        {
            { "configVersion", 5 },
            { "globalMaxTps", 25 },
            { "upstreams", new BsonArray
                {
                    new BsonDocument
                    {
                        { "id", "partner-a" },
                        { "baseUrl", "https://a.example.com" },
                        { "globalMaxTps", 25 },
                        { "authProfile", "apikey" }
                    }
                }
            },
            { "lanes", new BsonArray
                {
                    new BsonDocument
                    {
                        { "id", "payments" }, { "baseTps", 8 }, { "priority", 1 }, { "enabled", true },
                        { "upstreamId", "partner-a" }, { "maxTpsPerClient", 5 }
                    },
                    new BsonDocument
                    {
                        { "id", "default" }, { "baseTps", 2 }, { "priority", 999 }, { "enabled", true },
                        { "upstreamId", "partner-a" }
                    }
                }
            }
        };

        Assert.True(worker.TryMapBsonToRaw(doc, "h5", out var raw, out var err), err);
        Assert.Single(raw!.Upstreams!);
        Assert.Equal("partner-a", raw.Lanes[0].UpstreamId);
        Assert.Equal(5, raw.Lanes[0].MaxTpsPerClient);

        // Invalid type rejected
        doc["lanes"].AsBsonArray[0].AsBsonDocument["maxTpsPerClient"] = "five";
        Assert.False(worker.TryMapBsonToRaw(doc, "h5", out _, out var badErr));
        Assert.Contains("maxTpsPerClient", badErr);
    }
}
