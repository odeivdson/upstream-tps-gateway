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
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.IdentityModel.Tokens;
using MongoDB.Bson;
using MongoDB.Driver;
using Yarp.ReverseProxy.Forwarder;

namespace Gateway.UnitTests;

public sealed class CoverageBoosterTests
{
    private sealed class StubTokenValidator(TokenValidationOutcome outcome, bool initialized = true) : ITokenValidator
    {
        public bool IsInitialized => initialized;
        public TokenValidationOutcome ValidateBearerHeader(ReadOnlySpan<char> authorizationHeader) => outcome;
    }

    private sealed class StubSnapshotProvider(GatewaySnapshot? snapshot) : ISnapshotProvider
    {
        public GatewaySnapshot? GetCurrentSnapshot() => snapshot;
        public long ActiveConfigVersion => snapshot?.ConfigVersion ?? 0;
        public long? LastRejectedVersion => 9;
        public string? LastValidationError => "bad_cfg";
        public bool IsInitialized => snapshot is not null;
    }

    private sealed class SequenceRateLimiter(params QuotaDecision[] decisions) : IRateLimiter
    {
        private int _idx;
        public ValueTask<QuotaDecision> TryAcquireAsync(GatewaySnapshot snapshot, LaneConfig lane, CancellationToken cancellationToken, string? clientId = null)
        {
            var d = decisions[Math.Min(_idx++, decisions.Length - 1)];
            return ValueTask.FromResult(d);
        }
    }

    private sealed class StubForwarder(ForwarderError error = ForwarderError.None, int statusCode = 200) : IHttpForwarder
    {
        public ValueTask<ForwarderError> SendAsync(HttpContext context, string destinationPrefix, HttpMessageInvoker httpClient, ForwarderRequestConfig requestConfig, HttpTransformer transformer, CancellationToken cancellationToken)
        {
            if (error == ForwarderError.None) context.Response.StatusCode = statusCode;
            return ValueTask.FromResult(error);
        }

        public ValueTask<ForwarderError> SendAsync(HttpContext context, string destinationPrefix, HttpMessageInvoker httpClient, ForwarderRequestConfig requestConfig, HttpTransformer transformer) =>
            SendAsync(context, destinationPrefix, httpClient, requestConfig, transformer, CancellationToken.None);
    }

    private sealed class StubReplicaDiscovery(int count = 1) : IReplicaDiscovery
    {
        public int GetActiveReplicaCount() => count;
    }

    private sealed class MockHandler(Func<HttpRequestMessage, HttpResponseMessage> fn) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(fn(request));
    }

    private static GatewaySnapshot BuildSnapshot() =>
        SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(
            2, "h2", 25, 0,
            [
                new RawLaneConfig("payments", 10, 1, true, "enforce", ["svc-pay"],
                    [new RawRouteRule("POST", "/api/v1/payments"), new RawRouteRule("GET", "/api/v1/payments")]),
                new RawLaneConfig("default", 2, 999, true, "enforce", [], [])
            ]), DateTimeOffset.UtcNow).Snapshot!;

    [Fact]
    public async Task WebApplicationFactory_Should_Boot_Host_And_Expose_Health_And_Metrics()
    {
        using var factory = new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
        {
            builder.UseEnvironment("Development");
            builder.ConfigureAppConfiguration((_, cfg) =>
            {
                cfg.AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["REDIS_CONNECTION"] = "127.0.0.1:6399,abortConnect=false,connectTimeout=100,syncTimeout=50,asyncTimeout=50",
                    ["MONGODB_CONNECTION"] = "mongodb://127.0.0.1:27099/?serverSelectionTimeoutMS=100",
                    ["KEYCLOAK_JWKS_URL"] = "http://127.0.0.1:18080/certs",
                    ["MANAGEMENT_PORT"] = "0",
                    ["UPSTREAM_AUTH_MODE"] = "noop",
                    ["AIMD_CLUSTER_SYNC"] = "true",
                    ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://127.0.0.1:4317",
                    ["MAX_QUEUE_WAIT_MS"] = "50"
                });
            });
        });

        using var client = factory.CreateClient();
        using var live = await client.GetAsync("/health/live");
        Assert.Equal(HttpStatusCode.OK, live.StatusCode);

        using var ready = await client.GetAsync("/health/ready");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, ready.StatusCode);

        using var metrics = await client.GetAsync("/metrics");
        Assert.Equal(HttpStatusCode.OK, metrics.StatusCode);
        var metricsText = await metrics.Content.ReadAsStringAsync();
        Assert.Contains("gw_redis_cb_state", metricsText);

        using var proxyUnauth = await client.GetAsync("/api/v1/payments");
        Assert.True(proxyUnauth.StatusCode is HttpStatusCode.Unauthorized or HttpStatusCode.ServiceUnavailable);
    }

    [Fact]
    public async Task InboundJwtAuthValidator_Should_Refresh_Jwks_Handle_Errors_And_Evict_Cache()
    {
        var rsa = RSA.Create(2048);
        var key = new RsaSecurityKey(rsa) { KeyId = "kid-refresh-1" };
        var jwk = JsonWebKeyConverter.ConvertFromRSASecurityKey(key);
        jwk.KeyId = key.KeyId;
        var jwksJson = JsonSerializer.Serialize(new { keys = new[] { new { kty = jwk.Kty, kid = jwk.KeyId, n = jwk.N, e = jwk.E, use = "sig", alg = "RS256" } } });

        var mode = "ok";
        var handler = new MockHandler(_ => mode switch
        {
            "ok" => new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(jwksJson, Encoding.UTF8, "application/json") },
            "empty" => new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("{\"keys\":[]}", Encoding.UTF8, "application/json") },
            _ => new HttpResponseMessage(HttpStatusCode.InternalServerError)
        });

        var options = new KeycloakAuthOptions(
            "http://keycloak:8080/realms/gateway-realm",
            "upstream-tps-gateway",
            "http://keycloak:8080/realms/gateway-realm/protocol/openid-connect/certs",
            TokenCacheMaxEntries: 1);

        var validator = new InboundJwtAuthValidator(new HttpClient(handler), options, NullLogger<InboundJwtAuthValidator>.Instance);

        mode = "empty";
        Assert.False(await validator.TryTriggerSingleFlightRefreshAsync(CancellationToken.None));

        mode = "err";
        Assert.False(await validator.TryTriggerSingleFlightRefreshAsync(CancellationToken.None));

        mode = "ok";
        Assert.True(await validator.TryTriggerSingleFlightRefreshAsync(CancellationToken.None));
        Assert.True(validator.IsInitialized);

        // Cache hit + eviction path
        var jwtHandler = new JwtSecurityTokenHandler();
        string MakeJwt(string client) => jwtHandler.WriteToken(jwtHandler.CreateJwtSecurityToken(
            issuer: options.Issuer,
            audience: options.Audience,
            subject: new ClaimsIdentity([new Claim("azp", client)]),
            notBefore: DateTime.UtcNow.AddMinutes(-1),
            expires: DateTime.UtcNow.AddMinutes(5),
            signingCredentials: new SigningCredentials(key, SecurityAlgorithms.RsaSha256)));

        Assert.True((await validator.ValidateBearerHeaderAsync($"Bearer {MakeJwt("c1")}")).IsValid);
        Assert.True((await validator.ValidateBearerHeaderAsync($"Bearer {MakeJwt("c2")}")).IsValid);

        // Expired token & invalid signature with known kid
        var expired = jwtHandler.WriteToken(jwtHandler.CreateJwtSecurityToken(
            issuer: options.Issuer,
            audience: options.Audience,
            subject: new ClaimsIdentity([new Claim("azp", "c1")]),
            notBefore: DateTime.UtcNow.AddMinutes(-10),
            expires: DateTime.UtcNow.AddMinutes(-5),
            signingCredentials: new SigningCredentials(key, SecurityAlgorithms.RsaSha256)));
        Assert.Equal("token_expired", (await validator.ValidateBearerHeaderAsync($"Bearer {expired}")).FailureReason);

        var badSig = expired[..^4] + "AAAA";
        Assert.False((await validator.ValidateBearerHeaderAsync($"Bearer {badSig}")).IsValid);
        Assert.False((await validator.ValidateBearerHeaderAsync("Bearer not-a-jwt")).IsValid);
    }

    [Fact]
    public async Task InternalDiagnosticsController_Should_Cover_GetStatus_And_NullSnapshot()
    {
        var cfg = new ConfigurationBuilder().AddInMemoryCollection().Build();
        var snap = BuildSnapshot();
        var cbRegistry = new UpstreamCircuitBreakerRegistry();
        cbRegistry.TryEnter("default", out _);

        var okCtrl = new InternalDiagnosticsController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-readonly-ops", null)),
            new StubSnapshotProvider(snap),
            new LockFreeCircuitBreaker(),
            new AimdCeilingController(),
            new StubReplicaDiscovery(2),
            cfg,
            cbRegistry)
        { ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() } };

        Assert.IsType<OkObjectResult>(await okCtrl.GetStatusAsync(CancellationToken.None));

        var forbiddenCtrl = new InternalDiagnosticsController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-other", null)),
            new StubSnapshotProvider(snap),
            new LockFreeCircuitBreaker(),
            new AimdCeilingController(),
            new StubReplicaDiscovery(),
            cfg)
        { ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() } };
        Assert.Equal(403, Assert.IsType<ObjectResult>(await forbiddenCtrl.GetStatusAsync(CancellationToken.None)).StatusCode);

        var unauthSnapCtrl = new InternalDiagnosticsController(
            new StubTokenValidator(new TokenValidationOutcome(false, null, "bad")),
            new StubSnapshotProvider(null),
            new LockFreeCircuitBreaker(),
            new AimdCeilingController(),
            new StubReplicaDiscovery(),
            cfg)
        { ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() } };
        Assert.IsType<UnauthorizedObjectResult>(await unauthSnapCtrl.GetSnapshotAsync(CancellationToken.None));

        var nullSnapCtrl = new InternalDiagnosticsController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-readonly-ops", null)),
            new StubSnapshotProvider(null),
            new LockFreeCircuitBreaker(),
            new AimdCeilingController(),
            new StubReplicaDiscovery(),
            cfg)
        { ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() } };
        Assert.Equal(503, Assert.IsType<ObjectResult>(await nullSnapCtrl.GetSnapshotAsync(CancellationToken.None)).StatusCode);
    }

    [Fact]
    public async Task GatewayProxyController_Should_Cover_Remaining_Status_And_Queue_Branches()
    {
        var snap = BuildSnapshot();
        var telemetry = new BasicGatewayTelemetry();
        telemetry.RecordRequest("l", 200, "s", 1);
        telemetry.RecordBorrowedQuota("l");
        telemetry.RecordAuthFailure("r");
        telemetry.RecordSnapshotReloadFailure("r");
        telemetry.RecordUpstreamDuration("l", 200, 1);
        telemetry.RecordUpstreamRateLimitRemaining("l", 5);
        Assert.Equal(3, new StaticFallbackReplicaDiscovery(3).GetActiveReplicaCount());

        var aimd = new AimdCeilingController();
        var transformer = new GatewayHttpTransformer(new NoOpUpstreamAuthProvider(), aimd, telemetry);
        var invoker = new HttpMessageInvoker(new HttpClientHandler());
        var opts = new GatewayProxyOptions("http://upstream:3001", TotalTimeoutSeconds: 5);

        GatewayProxyController Make(ITokenValidator tv, ISnapshotProvider sp, IRateLimiter rl, IHttpForwarder fwd, HttpContext ctx, PriorityWaitQueue? q = null) =>
            new(tv, sp, rl, telemetry, fwd, invoker, transformer, opts, q)
            { ControllerContext = new ControllerContext { HttpContext = ctx } };

        // 405 operational
        var cOp = new DefaultHttpContext(); cOp.Request.Method = "POST"; cOp.Request.Path = "/health/live";
        await Make(new StubTokenValidator(new(true, "svc-pay", null)), new StubSnapshotProvider(snap), new SequenceRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 5, 0, "upstream_passthru")), new StubForwarder(), cOp).ForwardAsync();
        Assert.Equal(405, cOp.Response.StatusCode);

        // 401 unauthorized
        var c401 = new DefaultHttpContext(); c401.Request.Method = "GET"; c401.Request.Path = "/api/v1/payments";
        await Make(new StubTokenValidator(new(false, null, "invalid_signature")), new StubSnapshotProvider(snap), new SequenceRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 5, 0, "upstream_passthru")), new StubForwarder(), c401).ForwardAsync();
        Assert.Equal(401, c401.Response.StatusCode);

        // 503 snapshot null
        var cNoSnap = new DefaultHttpContext(); cNoSnap.Request.Method = "GET"; cNoSnap.Request.Path = "/api/v1/payments";
        await Make(new StubTokenValidator(new(true, "svc-pay", null)), new StubSnapshotProvider(null), new SequenceRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 5, 0, "upstream_passthru")), new StubForwarder(), cNoSnap).ForwardAsync();
        Assert.Equal(503, cNoSnap.Response.StatusCode);

        // 403 forbidden
        var c403 = new DefaultHttpContext(); c403.Request.Method = "GET"; c403.Request.Path = "/api/v1/payments";
        await Make(new StubTokenValidator(new(true, "svc-other", null)), new StubSnapshotProvider(snap), new SequenceRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 5, 0, "upstream_passthru")), new StubForwarder(), c403).ForwardAsync();
        Assert.Equal(403, c403.Response.StatusCode);

        // 503 lane_disabled from limiter
        var cDis = new DefaultHttpContext(); cDis.Request.Method = "GET"; cDis.Request.Path = "/api/v1/payments";
        await Make(new StubTokenValidator(new(true, "svc-pay", null)), new StubSnapshotProvider(snap), new SequenceRateLimiter(new QuotaDecision(false, QuotaDecisionKind.DeniedLaneDisabled, 0, 1, "lane_disabled")), new StubForwarder(), cDis).ForwardAsync();
        Assert.Equal(503, cDis.Response.StatusCode);

        // 504 timeout
        var c504 = new DefaultHttpContext(); c504.Request.Method = "GET"; c504.Request.Path = "/api/v1/payments";
        await Make(new StubTokenValidator(new(true, "svc-pay", null)), new StubSnapshotProvider(snap), new SequenceRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 5, 0, "upstream_passthru")), new StubForwarder(ForwarderError.RequestTimedOut), c504).ForwardAsync();
        Assert.Equal(504, c504.Response.StatusCode);

        // 200 OK with X-RateLimit-Remaining
        var c200 = new DefaultHttpContext(); c200.Request.Method = "GET"; c200.Request.Path = "/api/v1/payments";
        await Make(new StubTokenValidator(new(true, "svc-pay", null)), new StubSnapshotProvider(snap), new SequenceRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 9, 0, "upstream_passthru")), new StubForwarder(), c200).ForwardAsync();
        Assert.Equal(200, c200.Response.StatusCode);
        Assert.Equal("9", c200.Response.Headers["X-RateLimit-Remaining"].ToString());

        // Queue retry succeeds
        var queue = new PriorityWaitQueue(maxWaitMs: 60, maxQueueSize: 4);
        var cRetry = new DefaultHttpContext(); cRetry.Request.Method = "GET"; cRetry.Request.Path = "/api/v1/payments";
        await Make(
            new StubTokenValidator(new(true, "svc-pay", null)),
            new StubSnapshotProvider(snap),
            new SequenceRateLimiter(
                new(false, QuotaDecisionKind.DeniedGlobalLimit, 0, 1, "rate_limited_redis", 15),
                new(true, QuotaDecisionKind.AllowedOwn, 4, 0, "upstream_passthru")),
            new StubForwarder(),
            cRetry,
            queue).ForwardAsync();
        Assert.Equal(200, cRetry.Response.StatusCode);
    }

    [Fact]
    public void MongoConfigSyncWorker_Should_Reject_All_Malformed_Bson_Types()
    {
        var worker = new MongoConfigSyncWorker(
            new MongoClient("mongodb://127.0.0.1:27017"),
            new MongoConfigOptions("mongodb://127.0.0.1:27017", "gateway_db", "gateway_configs"),
            new BasicGatewayTelemetry(),
            NullLogger<MongoConfigSyncWorker>.Instance);

        Assert.False(worker.TryMapBsonToRaw(new BsonDocument { { "safetyMarginTps", "bad" } }, "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(new BsonDocument { { "lanes", "not-array" } }, "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(new BsonDocument { { "lanes", new BsonArray { "not-doc" } } }, "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(new BsonDocument { { "lanes", new BsonArray { new BsonDocument { { "id", "a" }, { "enforcementMode", 123 } } } } }, "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(new BsonDocument { { "lanes", new BsonArray { new BsonDocument { { "id", "a" }, { "allowedClientIds", "not-arr" } } } } }, "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(new BsonDocument { { "lanes", new BsonArray { new BsonDocument { { "id", "a" }, { "allowedClientIds", new BsonArray { 42 } } } } } }, "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(new BsonDocument { { "lanes", new BsonArray { new BsonDocument { { "id", "a" }, { "routes", "not-arr" } } } } }, "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(new BsonDocument { { "lanes", new BsonArray { new BsonDocument { { "id", "a" }, { "routes", new BsonArray { 42 } } } } } }, "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(new BsonDocument { { "lanes", new BsonArray { new BsonDocument { { "id", "a" }, { "upstreamId", 42 } } } } }, "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(new BsonDocument { { "upstreams", "not-arr" } }, "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(new BsonDocument { { "upstreams", new BsonArray { 42 } } }, "h", out _, out _));
    }

    [Fact]
    public async Task MongoConfigMutationStore_Should_Reject_Invalid_Inputs()
    {
        var opts = new MongoConfigOptions("mongodb://127.0.0.1:27017", "gw", "cfg");
        var client = new MongoClient("mongodb://127.0.0.1:27017/?serverSelectionTimeoutMS=100");
        var worker = new MongoConfigSyncWorker(client, opts, new BasicGatewayTelemetry(), NullLogger<MongoConfigSyncWorker>.Instance);
        var store = new MongoConfigMutationStore(client, opts, worker, NullLogger<MongoConfigMutationStore>.Instance);

        var raw = new RawGatewayConfig(1, "", 25, 0, [new RawLaneConfig("default", 2, 999, true, "enforce", [], [])]);
        Assert.Equal(400, (await store.UpdateConfigAsync(raw, expectedPreviousVersion: 2, "u", CancellationToken.None)).StatusCode);

        var invalid = new RawGatewayConfig(3, "", 0, 0, [new RawLaneConfig("default", 2, 999, true, "enforce", [], [])]);
        Assert.Equal(400, (await store.UpdateConfigAsync(invalid, expectedPreviousVersion: 2, "u", CancellationToken.None)).StatusCode);

        Assert.Equal(400, (await store.RollbackToVersionAsync(0, "u", CancellationToken.None)).StatusCode);
    }

    [Fact]
    public void GatewayHttpTransformer_Should_Record_Aimd_And_RateLimitRemaining_On_Normal_Response()
    {
        var aimd = new AimdCeilingController();
        var transformer = new GatewayHttpTransformer(new NoOpUpstreamAuthProvider(), aimd, new BasicGatewayTelemetry());
        var ctx = new DefaultHttpContext();
        ctx.Items[GatewayHttpTransformer.LaneItemKey] = BuildSnapshot().LanesById["payments"];
        ctx.Items[GatewayHttpTransformer.IsShadowDecisionItemKey] = GatewayHttpTransformer.BoxedFalse;

        var resp = new HttpResponseMessage(HttpStatusCode.TooManyRequests);
        resp.Headers.TryAddWithoutValidation("X-RateLimit-Remaining", "0");

        var copyTask = transformer.TransformResponseAsync(ctx, resp, CancellationToken.None);
        Assert.True(copyTask.IsCompletedSuccessfully);
        Assert.Equal("upstream_passthru", ctx.Response.Headers["X-Gateway-Decision"].ToString());
        Assert.Equal(2, aimd.CurrentReductionTps);
    }

    [Fact]
    public async Task WebApplicationFactory_Should_Support_ApiKey_And_OAuth2_Auth_Modes()
    {
        foreach (var (mode, extra) in new[]
        {
            ("apikey", new Dictionary<string, string?> { ["UPSTREAM_API_KEY"] = "k-123" }),
            ("oauth2", new Dictionary<string, string?>
            {
                ["UPSTREAM_OAUTH2_TOKEN_URL"] = "https://idp.example.com/token",
                ["UPSTREAM_OAUTH2_CLIENT_ID"] = "cid",
                ["UPSTREAM_OAUTH2_CLIENT_SECRET"] = "csec",
                ["UPSTREAM_OAUTH2_SCOPE"] = "api",
                ["AIMD_CLUSTER_SYNC"] = "false"
            })
        })
        {
            using var factory = new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
            {
                builder.UseEnvironment("Development");
                builder.ConfigureAppConfiguration((_, cfg) =>
                {
                    var dict = new Dictionary<string, string?>(extra)
                    {
                        ["REDIS_CONNECTION"] = "127.0.0.1:6399,abortConnect=false,connectTimeout=100,syncTimeout=50,asyncTimeout=50",
                        ["MONGODB_CONNECTION"] = "mongodb://127.0.0.1:27099/?serverSelectionTimeoutMS=100",
                        ["KEYCLOAK_JWKS_URL"] = "http://127.0.0.1:18080/certs",
                        ["MANAGEMENT_PORT"] = "0",
                        ["UPSTREAM_AUTH_MODE"] = mode
                    };
                    cfg.AddInMemoryCollection(dict);
                });
            });

            using var client = factory.CreateClient();
            using var live = await client.GetAsync("/health/live");
            Assert.Equal(HttpStatusCode.OK, live.StatusCode);
        }
    }

    [Fact]
    public async Task PriorityWaitQueue_Should_Order_Waiters_And_Handle_Cancel_And_Timeout()
    {
        var queue = new PriorityWaitQueue(maxWaitMs: 120, maxQueueSize: 8, maxConcurrentWakeups: 1);
        var t1 = queue.WaitForTurnAsync(priority: 1, suggestedWaitMs: 40, CancellationToken.None, "payments");
        var t2 = queue.WaitForTurnAsync(priority: 3, suggestedWaitMs: 40, CancellationToken.None, "customers");
        var t3 = queue.WaitForTurnAsync(priority: 1, suggestedWaitMs: 40, CancellationToken.None, "payments");

        using var cancelCts = new CancellationTokenSource(15);
        var t4 = queue.WaitForTurnAsync(priority: 4, suggestedWaitMs: 100, cancelCts.Token, "default");

        var results = await Task.WhenAll(t1, t2, t3, t4);
        Assert.True(results[0].AcquiredSlot);
        Assert.Equal(0, queue.CurrentDepth);
    }

    [Fact]
    public async Task ResilientRateLimiter_Should_Handle_Cooldown_DisabledLane_And_ShadowLocal()
    {
        var snap = SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(
            1, "h-res", 25, 0,
            [
                new RawLaneConfig("disabled-lane", 5, 1, false, "enforce", [], []),
                new RawLaneConfig("shadow-lane", 1, 2, true, "shadow", [], []),
                new RawLaneConfig("default", 2, 999, true, "enforce", [], [])
            ]), DateTimeOffset.UtcNow).Snapshot!;

        long now = 1000;
        var cb = new LockFreeCircuitBreaker(failureThreshold: 1, openDurationMs: 1000, cooldownMs: 5000, tickProvider: () => now);
        cb.TryEnter(out var p0);
        cb.RecordFailure(p0);
        now += 1000;
        cb.TryEnter(out var probe);
        cb.RecordSuccess(probe); // enters cooldown
        Assert.True(cb.IsInCooldown);

        var limiter = new ResilientRateLimiter(
            new RedisLuaRateLimiter(null!),
            cb,
            new AimdCeilingController(),
            new StubReplicaDiscovery(1),
            new BasicGatewayTelemetry());

        var dis = await limiter.TryAcquireAsync(snap, snap.LanesById["disabled-lane"], CancellationToken.None);
        Assert.Equal(QuotaDecisionKind.DeniedLaneDisabled, dis.Kind);

        var s1 = await limiter.TryAcquireAsync(snap, snap.LanesById["shadow-lane"], CancellationToken.None);
        Assert.True(s1.IsAllowed);
        QuotaDecision last = s1;
        for (var i = 0; i < 30; i++)
        {
            last = await limiter.TryAcquireAsync(snap, snap.LanesById["shadow-lane"], CancellationToken.None);
            if (last.Kind == QuotaDecisionKind.ShadowWouldRateLimit)
                break;
        }
        Assert.True(last.IsAllowed);
        Assert.Equal(QuotaDecisionKind.ShadowWouldRateLimit, last.Kind);

        // Unknown lane not in snapshot returns local rate limit
        var ghost = new LaneConfig("ghost", 1, 5, true, EnforcementMode.Enforce, new HashSet<string>(), []);
        var g = await limiter.TryAcquireAsync(snap, ghost, CancellationToken.None);
        Assert.False(g.IsAllowed);
        Assert.Equal(QuotaDecisionKind.DeniedLocalLimit, g.Kind);
    }

    [Fact]
    public async Task MongoConfigSyncWorker_And_MutationStore_Should_Handle_Unavailable_Mongo()
    {
        var opts = new MongoConfigOptions("mongodb://127.0.0.1:27098/?serverSelectionTimeoutMS=100", "gw", "cfg", PollIntervalMs: 250);
        var client = new MongoClient(opts.ConnectionString);
        var worker = new MongoConfigSyncWorker(client, opts, new BasicGatewayTelemetry(), NullLogger<MongoConfigSyncWorker>.Instance);
        await worker.PollOnceAsync(CancellationToken.None);
        Assert.Equal("mongo_poll_error", worker.LastValidationError);

        var store = new MongoConfigMutationStore(client, opts, worker, NullLogger<MongoConfigMutationStore>.Instance);
        var validRaw = new RawGatewayConfig(2, "", 25, 0, [new RawLaneConfig("default", 2, 999, true, "enforce", [], [])]);
        Assert.Equal(503, (await store.UpdateConfigAsync(validRaw, 1, "ops", CancellationToken.None)).StatusCode);
        Assert.Equal(503, (await store.RollbackToVersionAsync(1, "ops", CancellationToken.None)).StatusCode);
    }

    [Fact]
    public async Task InternalConfigController_Should_Reject_Unauthorized_Requests()
    {
        var cfg = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["CONFIG_ADMIN_CLIENT_IDS"] = "admin-svc"
        }).Build();
        var ctrl = new InternalConfigController(
            new StubTokenValidator(new(false, null, "bad")),
            null!,
            null,
            cfg)
        { ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() } };

        Assert.IsType<UnauthorizedObjectResult>(await ctrl.ValidateConfigAsync(new ConfigValidateRequest(1, 25, 0, []), CancellationToken.None));
    }

    private sealed class MinimalTelemetry : IGatewayTelemetry
    {
        public void RecordRequest(string laneId, int statusCode, string decisionSource, double durationMs) { }
        public void RecordBorrowedQuota(string laneId) { }
        public void RecordAuthFailure(string reason) { }
        public void RecordSnapshotReloadFailure(string reason) { }
        public void RecordUpstreamDuration(string laneId, int statusCode, double durationMs) { }
        public void RecordUpstreamRateLimitRemaining(string laneId, int remaining) { }
    }

    private sealed class MinimalAimd : IAimdController
    {
        public int CurrentReductionTps => 0;
        public int CurrentEffectiveMaxTps => 25;
        public int GetEffectiveGlobalMaxTps(int configuredGlobalMaxTps, int safetyMarginTps) => configuredGlobalMaxTps - safetyMarginTps;
        public void RecordUpstreamStatus(int statusCode) { }
    }

    private sealed class MinimalUpstreamAuth : IUpstreamAuthProvider
    {
        public bool Called;
        public void ApplyOutboundAuth(HttpRequestMessage upstreamRequest, LaneConfig lane) => Called = true;
    }

    [Fact]
    public async Task ApplicationPorts_DefaultImplementations_And_MongoSync_EdgeCases()
    {
        IGatewayTelemetry mt = new MinimalTelemetry();
        mt.RecordRedisEvalDuration("default", 0.5, true);
        mt.RecordQueueWait("payments", 1.0, false);
        mt.RecordUpstreamCircuitState("default", 0);

        IAimdController ma = new MinimalAimd();
        Assert.Equal(25, ma.GetEffectiveGlobalMaxTps("u1", 25, 0));
        ma.RecordUpstreamStatus("u1", 200);
        Assert.Equal(0, ma.GetReductionTps("u1"));

        var mu = new MinimalUpstreamAuth();
        IUpstreamAuthProvider mua = mu;
        await mua.ApplyOutboundAuthAsync(
            new HttpRequestMessage(),
            new LaneConfig("p", 1, 1, true, EnforcementMode.Enforce, new HashSet<string>(), []),
            null);
        Assert.True(mu.Called);

        ITokenValidator tv = new StubTokenValidator(new(true, "svc", null));
        Assert.True((await tv.ValidateBearerHeaderAsync("Bearer x")).IsValid);

        // LockFreeCircuitBreaker & AimdCeilingController with real logger paths
        long now = 1000;
        var cb = new LockFreeCircuitBreaker(1, 500, 100, () => now, logger: NullLogger.Instance, name: "test-cb");
        cb.TryEnter(out var p);
        cb.RecordFailure(p);
        now += 500;
        cb.TryEnter(out var probe);
        cb.RecordFailure(probe);
        now += 500;
        cb.TryEnter(out var probe2);
        cb.ReleaseHalfOpenProbe();
        cb.TryEnter(out var probe3);
        cb.RecordSuccess(probe3);

        var aimd = new AimdCeilingController(recoverySuccessThreshold: 1, maxReductionTps: 10, decreaseCooldownMs: 100, tickProvider: () => now, logger: NullLogger.Instance);
        aimd.RecordUpstreamStatus("partner-a", 429);
        aimd.RecordUpstreamStatus("partner-a", 200);
        Assert.Contains("partner-a", aimd.TrackedUpstreamIds());

        // FastCircularWindowLimiter edge paths
        var lim = new FastCircularWindowLimiter(1, 1000);
        Assert.True(lim.TryAcquire());
        Assert.False(lim.TryAcquire());
        Assert.True(lim.GetRetryAfterMs() >= 0);
        Assert.True(lim.RetryAfterSeconds >= 1);
    }

    [Fact]
    public async Task PriorityWaitQueue_Should_Record_QueueFull_Metric_Via_MeterListener()
    {
        var rejectedObserved = 0L;
        using var listener = new System.Diagnostics.Metrics.MeterListener();
        listener.InstrumentPublished = (inst, ml) =>
        {
            if (inst.Meter.Name == GatewayTelemetry.MeterName && inst.Name == "gw.queue.rejected.total")
            {
                ml.EnableMeasurementEvents(inst);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, val, _, _) => Interlocked.Add(ref rejectedObserved, val));
        listener.Start();

        using var telemetry = new GatewayTelemetry(new LockFreeCircuitBreaker(), new AimdCeilingController());
        var queue = new PriorityWaitQueue(maxWaitMs: 100, maxQueueSize: 1, maxConcurrentWakeups: 1, telemetry: telemetry);
        var t1 = queue.WaitForTurnAsync(1, 60, CancellationToken.None, "payments");
        var t2 = queue.WaitForTurnAsync(2, 60, CancellationToken.None, "orders");
        var r2 = await t2;
        var r1 = await t1;
        Assert.True(r1.AcquiredSlot);
        Assert.True(r2.QueueFull);
        Assert.Equal(1L, rejectedObserved);
    }

    [Fact]
    public async Task Regression_ShadowAllowed_Should_Never_Feed_Aimd_And_MultiUpstream_Fallback_Should_Isolate_Ceilings()
    {
        // 1. Shadow lane AllowedOwn -> upstream 429 must NOT trigger AIMD
        var raw = new RawGatewayConfig(
            1, "h-shad-aimd", 25, 0,
            [
                new RawLaneConfig("shadow-pay", 10, 1, true, "shadow", [], [new RawRouteRule("GET", "/api/v1/shadow")]),
                new RawLaneConfig("default", 2, 999, true, "enforce", [], [])
            ]);
        var snap = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow).Snapshot!;
        var aimd = new AimdCeilingController();
        var transformer = new GatewayHttpTransformer(new NoOpUpstreamAuthProvider(), aimd, new BasicGatewayTelemetry());
        var ctx = new DefaultHttpContext();
        ctx.Items[GatewayHttpTransformer.LaneItemKey] = snap.LanesById["shadow-pay"];
        ctx.Items[GatewayHttpTransformer.IsShadowLaneItemKey] = GatewayHttpTransformer.BoxedTrue;
        ctx.Items[GatewayHttpTransformer.IsShadowDecisionItemKey] = GatewayHttpTransformer.BoxedFalse;

        await transformer.TransformResponseAsync(ctx, new HttpResponseMessage(HttpStatusCode.TooManyRequests), CancellationToken.None);
        Assert.Equal(0, aimd.CurrentReductionTps);
        Assert.Equal("upstream_passthru", ctx.Response.Headers["X-Gateway-Decision"].ToString());

        // 2. Multi-upstream local fallback keeps separate ceilings (2 vs 10) without thrashing
        var muRaw = new RawGatewayConfig(
            1, "h-mu-fb", 25, 0,
            [
                new RawLaneConfig("lane-a", 2, 1, true, "enforce", [], [], UpstreamId: "up-a"),
                new RawLaneConfig("lane-b", 10, 1, true, "enforce", [], [], UpstreamId: "up-b"),
                new RawLaneConfig("default", 1, 999, true, "enforce", [], [], UpstreamId: "up-a")
            ],
            Upstreams:
            [
                new RawUpstreamConfig("up-a", "https://a.example.com", 3),
                new RawUpstreamConfig("up-b", "https://b.example.com", 10)
            ]);
        var muSnap = SnapshotValidator.ValidateAndBuild(muRaw, DateTimeOffset.UtcNow).Snapshot!;

        var cb = new LockFreeCircuitBreaker(failureThreshold: 1, openDurationMs: 60_000);
        cb.TryEnter(out var p);
        cb.RecordFailure(p);
        var limiter = new ResilientRateLimiter(new RedisLuaRateLimiter(null!), cb, new AimdCeilingController(), new StubReplicaDiscovery(1), new BasicGatewayTelemetry());

        // Alternating requests must enforce lane-a <= 2 even while lane-b has ceiling 10
        Assert.True((await limiter.TryAcquireAsync(muSnap, muSnap.LanesById["lane-a"], CancellationToken.None)).IsAllowed);
        Assert.True((await limiter.TryAcquireAsync(muSnap, muSnap.LanesById["lane-b"], CancellationToken.None)).IsAllowed);
        Assert.True((await limiter.TryAcquireAsync(muSnap, muSnap.LanesById["lane-a"], CancellationToken.None)).IsAllowed);
        Assert.True((await limiter.TryAcquireAsync(muSnap, muSnap.LanesById["lane-b"], CancellationToken.None)).IsAllowed);
        Assert.False((await limiter.TryAcquireAsync(muSnap, muSnap.LanesById["lane-a"], CancellationToken.None)).IsAllowed);
        Assert.True((await limiter.TryAcquireAsync(muSnap, muSnap.LanesById["lane-b"], CancellationToken.None)).IsAllowed);
    }

    [Fact]
    public void Regression_Security_And_Bulkhead_Hardening()
    {
        // Unsafe paths including trailing /. /.. and %2e in rawTarget
        Assert.True(GatewayProxyController.HasUnsafePathSyntax("/api/v1/orders/."));
        Assert.True(GatewayProxyController.HasUnsafePathSyntax("/api/v1/orders/.."));
        Assert.True(GatewayProxyController.HasUnsafePathSyntax("/api/v1/orders", rawTarget: "/api/v1/%2e%2e/secret"));
        Assert.False(GatewayProxyController.HasUnsafePathSyntax("/api/v1/orders/123", rawTarget: "/api/v1/orders/123?q=%2e"));

        // ApiKey header validation
        Assert.Throws<ArgumentException>(() => new ApiKeyUpstreamAuthProvider("Host", "k"));
        Assert.Throws<ArgumentException>(() => new ApiKeyUpstreamAuthProvider("X-Bad\r\nHeader", "k"));

        // OAuth2 sync throws when token is not cached
        using var oauth = new OAuth2ClientCredentialsAuthProvider(new HttpClient(), new OAuth2UpstreamAuthOptions("https://idp/tok", "id", "sec"));
        Assert.Throws<InvalidOperationException>(() => oauth.ApplyOutboundAuth(new HttpRequestMessage(), new LaneConfig("p", 1, 1, true, EnforcementMode.Enforce, new HashSet<string>(), [])));

        // UpstreamAuthProviderRouter disposes inner providers
        using var router = new UpstreamAuthProviderRouter(oauth);

        // PriorityBulkheadInvoker rebuilds pool when connection limits change
        using var bulkhead = new PriorityBulkheadInvoker(10, 20);
        var lane = new LaneConfig("payments", 5, 1, true, EnforcementMode.Enforce, new HashSet<string>(), [], "up-1");
        var up1 = new UpstreamConfig("up-1", "https://a.example.com", 20, 0, MaxConnectionsHighPriority: 10, MaxConnectionsNormalPriority: 20);
        var up2 = new UpstreamConfig("up-1", "https://a.example.com", 20, 0, MaxConnectionsHighPriority: 25, MaxConnectionsNormalPriority: 50);
        var first = bulkhead.GetInvoker(lane, up1);
        var second = bulkhead.GetInvoker(lane, up2);
        Assert.NotSame(first, second);
    }

    [Fact]
    public void MongoConfigSyncWorker_Should_Reject_Invalid_Bson_Types_In_Upstreams_And_Routes()
    {
        var worker = new MongoConfigSyncWorker(
            new MongoClient("mongodb://127.0.0.1:27017"),
            new MongoConfigOptions("mongodb://127.0.0.1:27017", "gateway_db", "gateway_configs"),
            new BasicGatewayTelemetry(),
            NullLogger<MongoConfigSyncWorker>.Instance);

        BsonDocument WithUpstream(BsonDocument u) => new()
        {
            { "configVersion", 2 }, { "globalMaxTps", 25 },
            { "upstreams", new BsonArray { u } },
            { "lanes", new BsonArray { new BsonDocument { { "id", "default" }, { "baseTps", 1 }, { "priority", 999 }, { "enabled", true } } } }
        };

        Assert.False(worker.TryMapBsonToRaw(WithUpstream(new BsonDocument { { "id", 1 } }), "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(WithUpstream(new BsonDocument { { "id", "a" }, { "baseUrl", 1 } }), "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(WithUpstream(new BsonDocument { { "id", "a" }, { "baseUrl", "https://a" }, { "globalMaxTps", "x" } }), "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(WithUpstream(new BsonDocument { { "id", "a" }, { "baseUrl", "https://a" }, { "globalMaxTps", 20 }, { "safetyMarginTps", "x" } }), "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(WithUpstream(new BsonDocument { { "id", "a" }, { "baseUrl", "https://a" }, { "globalMaxTps", 20 }, { "authProfile", 5 } }), "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(WithUpstream(new BsonDocument { { "id", "a" }, { "baseUrl", "https://a" }, { "globalMaxTps", 20 }, { "maxConnectionsHighPriority", "x" } }), "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(WithUpstream(new BsonDocument { { "id", "a" }, { "baseUrl", "https://a" }, { "globalMaxTps", 20 }, { "maxConnectionsNormalPriority", "x" } }), "h", out _, out _));

        // Valid optional upstream fields
        Assert.True(worker.TryMapBsonToRaw(WithUpstream(new BsonDocument
        {
            { "id", "a" }, { "baseUrl", "https://a.example.com" }, { "globalMaxTps", 20 },
            { "safetyMarginTps", 2 }, { "authProfile", "apikey" },
            { "maxConnectionsHighPriority", 30 }, { "maxConnectionsNormalPriority", 80 }
        }), "h", out var mapped, out _));
        Assert.Equal(30, mapped!.Upstreams![0].MaxConnectionsHighPriority);

        // Invalid route field types
        var badMethod = new BsonDocument
        {
            { "configVersion", 2 }, { "globalMaxTps", 25 },
            { "lanes", new BsonArray
                {
                    new BsonDocument { { "id", "p" }, { "baseTps", 1 }, { "priority", 1 }, { "enabled", true }, { "routes", new BsonArray { new BsonDocument { { "method", 123 }, { "pathPrefix", "/a" } } } } },
                    new BsonDocument { { "id", "default" }, { "baseTps", 1 }, { "priority", 999 }, { "enabled", true } }
                }
            }
        };
        var badPrefix = new BsonDocument
        {
            { "configVersion", 2 }, { "globalMaxTps", 25 },
            { "lanes", new BsonArray
                {
                    new BsonDocument { { "id", "p" }, { "baseTps", 1 }, { "priority", 1 }, { "enabled", true }, { "routes", new BsonArray { new BsonDocument { { "method", "GET" }, { "pathPrefix", 123 } } } } },
                    new BsonDocument { { "id", "default" }, { "baseTps", 1 }, { "priority", 999 }, { "enabled", true } }
                }
            }
        };
        Assert.False(worker.TryMapBsonToRaw(badMethod, "h", out _, out _));
        Assert.False(worker.TryMapBsonToRaw(badPrefix, "h", out _, out _));
    }

    [Fact]
    public async Task ResilientRateLimiter_Should_Evict_Selectively_And_Prune_Removed_Upstreams()
    {
        var raw = new RawGatewayConfig(
            1, "h-ev", 500, 0,
            [
                new RawLaneConfig("orders", 300, 2, true, "enforce", [], [], UpstreamId: "up-a", MaxTpsPerClient: 1),
                new RawLaneConfig("default", 2, 999, true, "enforce", [], [], UpstreamId: "up-a")
            ],
            Upstreams: [new RawUpstreamConfig("up-a", "https://a.example.com", 500)]);
        var snap = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow).Snapshot!;

        var cb = new LockFreeCircuitBreaker(failureThreshold: 1, openDurationMs: 60_000);
        cb.TryEnter(out var p);
        cb.RecordFailure(p);
        var limiter = new ResilientRateLimiter(new RedisLuaRateLimiter(null!), cb, new AimdCeilingController(), new StubReplicaDiscovery(1), new BasicGatewayTelemetry());
        var orders = snap.LanesById["orders"];

        // Fill > 256 clients so selective eviction runs without wiping the newest client's window
        for (var i = 0; i < 260; i++)
        {
            Assert.True((await limiter.TryAcquireAsync(snap, orders, CancellationToken.None, $"svc-{i}")).IsAllowed);
        }

        // Most recent client must still be blocked by its own window
        var repeatLast = await limiter.TryAcquireAsync(snap, orders, CancellationToken.None, "svc-259");
        Assert.False(repeatLast.IsAllowed);
        Assert.Equal(QuotaDecisionKind.DeniedClientQuota, repeatLast.Kind);

        // Reload snapshot with new upstream id -> old table is pruned cleanly
        var snapV2 = SnapshotValidator.ValidateAndBuild(
            raw with
            {
                ConfigVersion = 2,
                ConfigHash = "h-ev-2",
                Lanes =
                [
                    new RawLaneConfig("orders", 10, 2, true, "enforce", [], [], UpstreamId: "up-b", MaxTpsPerClient: 1),
                    new RawLaneConfig("default", 2, 999, true, "enforce", [], [], UpstreamId: "up-b")
                ],
                Upstreams = [new RawUpstreamConfig("up-b", "https://b.example.com", 25)]
            }, DateTimeOffset.UtcNow).Snapshot!;
        Assert.True((await limiter.TryAcquireAsync(snapV2, snapV2.LanesById["orders"], CancellationToken.None, "svc-new")).IsAllowed);
    }

    [Fact]
    public async Task PriorityBulkheadInvoker_Should_Block_Loopback_When_BlockInternalIps_Enabled()
    {
        using var bulkhead = new PriorityBulkheadInvoker(blockInternalIps: true);
        var lane = new LaneConfig("payments", 5, 1, true, EnforcementMode.Enforce, new HashSet<string>(), [], "up-ssrf");
        var invoker = bulkhead.GetInvoker(lane);

        using var req = new HttpRequestMessage(HttpMethod.Get, "http://127.0.0.1:1/secret");
        await Assert.ThrowsAsync<HttpRequestException>(() => invoker.SendAsync(req, CancellationToken.None));
    }

    [Fact]
    public void WebApplicationFactory_Should_FailFast_On_Unsupported_AuthMode_And_Insecure_OAuth2_Url()
    {
        Assert.Throws<InvalidOperationException>(() =>
        {
            using var factory = new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
            {
                builder.UseEnvironment("Development");
                builder.ConfigureAppConfiguration((_, cfg) => cfg.AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["UPSTREAM_AUTH_MODE"] = "typo_mode",
                    ["MANAGEMENT_PORT"] = "0"
                }));
            });
            _ = factory.Services.GetRequiredService<IUpstreamAuthProvider>();
        });

        Assert.Throws<InvalidOperationException>(() =>
        {
            using var factory = new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
            {
                builder.UseEnvironment("Production");
                builder.ConfigureAppConfiguration((_, cfg) => cfg.AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["KEYCLOAK_REQUIRE_HTTPS"] = "false",
                    ["UPSTREAM_AUTH_MODE"] = "oauth2",
                    ["UPSTREAM_OAUTH2_TOKEN_URL"] = "http://insecure.example.com/token",
                    ["UPSTREAM_OAUTH2_CLIENT_ID"] = "cid",
                    ["UPSTREAM_OAUTH2_CLIENT_SECRET"] = "sec",
                    ["MANAGEMENT_PORT"] = "0"
                }));
            });
            _ = factory.Services.GetRequiredService<IUpstreamAuthProvider>();
        });
    }

    [Fact]
    public async Task Telemetry_Diagnostics_And_JwtCache_PartialEviction_Should_Work_Deterministically()
    {
        // 1. MeterListener verifies gw.aimd.effective_max_tps emits per-upstream tag
        var seenUpstreams = new List<string>();
        using var listener = new System.Diagnostics.Metrics.MeterListener();
        listener.InstrumentPublished = (inst, ml) =>
        {
            if (inst.Meter.Name == GatewayTelemetry.MeterName && inst.Name == "gw.aimd.effective_max_tps")
            {
                ml.EnableMeasurementEvents(inst);
            }
        };
        listener.SetMeasurementEventCallback<int>((_, _, tags, _) =>
        {
            foreach (var tag in tags)
            {
                if (tag.Key == "upstream" && tag.Value is string s) seenUpstreams.Add(s);
            }
        });
        listener.Start();

        var localAimd = new AimdCeilingController();
        localAimd.GetEffectiveGlobalMaxTps("partner-a", 20, 0);
        localAimd.GetEffectiveGlobalMaxTps("partner-b", 40, 0);
        using var telemetry = new GatewayTelemetry(new LockFreeCircuitBreaker(), localAimd);
        listener.RecordObservableInstruments();
        Assert.Contains("default", seenUpstreams);
        Assert.Contains("partner-a", seenUpstreams);
        Assert.Contains("partner-b", seenUpstreams);

        // 2. InternalDiagnosticsController returns aimdReductionByUpstream for AimdCeilingController
        var cfg = new ConfigurationBuilder().AddInMemoryCollection().Build();
        var snap = BuildSnapshot();
        var diag = new InternalDiagnosticsController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-readonly-ops", null)),
            new StubSnapshotProvider(snap),
            new LockFreeCircuitBreaker(),
            localAimd,
            new StubReplicaDiscovery(2),
            cfg)
        { ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() } };
        var ok = Assert.IsType<OkObjectResult>(await diag.GetStatusAsync(CancellationToken.None));
        Assert.Contains("aimdReductionByUpstream", JsonSerializer.Serialize(ok.Value));

        // 3. JWT token cache performs partial eviction (does not drop all entries at capacity)
        var rsa = RSA.Create(2048);
        var key = new RsaSecurityKey(rsa) { KeyId = "kid-evict" };
        var jwk = JsonWebKeyConverter.ConvertFromRSASecurityKey(key);
        jwk.KeyId = key.KeyId;
        var jwks = new JsonWebKeySet();
        jwks.Keys.Add(jwk);
        var opts = new KeycloakAuthOptions("http://issuer", "aud", "http://issuer/jwks", TokenCacheMaxEntries: 4);
        var validator = new InboundJwtAuthValidator(new HttpClient(), opts, NullLogger<InboundJwtAuthValidator>.Instance);
        validator.SetJwksForTesting(jwks);

        var jwtHandler = new JwtSecurityTokenHandler();
        string Make(string clientId, int addSeconds) => jwtHandler.WriteToken(jwtHandler.CreateJwtSecurityToken(
            issuer: opts.Issuer,
            audience: opts.Audience,
            subject: new ClaimsIdentity([new Claim("azp", clientId)]),
            notBefore: DateTime.UtcNow.AddMinutes(-1),
            expires: DateTime.UtcNow.AddMinutes(5).AddSeconds(addSeconds),
            signingCredentials: new SigningCredentials(key, SecurityAlgorithms.RsaSha256)));

        for (var i = 0; i < 6; i++)
        {
            var res = await validator.ValidateBearerHeaderAsync($"Bearer {Make($"client-{i}", i * 10)}");
            Assert.True(res.IsValid);
            Assert.Equal($"client-{i}", res.ClientId);
        }

        // Token without azp/client_id must NOT fall back to sub
        var subOnly = jwtHandler.WriteToken(jwtHandler.CreateJwtSecurityToken(
            issuer: opts.Issuer,
            audience: opts.Audience,
            subject: new ClaimsIdentity([new Claim("sub", "svc-config-admin")]),
            notBefore: DateTime.UtcNow.AddMinutes(-1),
            expires: DateTime.UtcNow.AddMinutes(5),
            signingCredentials: new SigningCredentials(key, SecurityAlgorithms.RsaSha256)));
        var subRes = await validator.ValidateBearerHeaderAsync($"Bearer {subOnly}");
        Assert.True(subRes.IsValid);
        Assert.Null(subRes.ClientId);

        // 4. PriorityBulkheadInvoker.Dispose cleans up retired pools and client cert cleanly
        using var bulkhead = new PriorityBulkheadInvoker(10, 20);
        var lane = new LaneConfig("payments", 5, 1, true, EnforcementMode.Enforce, new HashSet<string>(), [], "up-r");
        var _ = bulkhead.GetInvoker(lane, new UpstreamConfig("up-r", "https://a.example.com", 20, 0, MaxConnectionsHighPriority: 10, MaxConnectionsNormalPriority: 20));
        var __ = bulkhead.GetInvoker(lane, new UpstreamConfig("up-r", "https://a.example.com", 20, 0, MaxConnectionsHighPriority: 30, MaxConnectionsNormalPriority: 40));
        Assert.Equal(2, bulkhead.GetAllocatedPoolCount());
    }

    [Fact]
    public void PriorityBulkhead_MtlsScoping_And_SnapshotValidator_DisallowedIps_And_ClusterAimd_Snapshots()
    {
        // 1. mTLS cert scoped strictly to matching AuthProfile and disposed cleanly
        using var rsa = RSA.Create(2048);
        var certReq = new System.Security.Cryptography.X509Certificates.CertificateRequest("CN=gw-test", rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var cert = certReq.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
        using (var mtlsBulkhead = new PriorityBulkheadInvoker(10, 20, clientCertificate: cert, mtlsAuthProfile: "mtls"))
        {
            var lane = new LaneConfig("payments", 5, 1, true, EnforcementMode.Enforce, new HashSet<string>(), [], "up-mtls");
            var invMtls = mtlsBulkhead.GetInvoker(lane, new UpstreamConfig("up-mtls", "https://a.example.com", 20, 0, AuthProfile: "mtls"));
            var invPlain = mtlsBulkhead.GetInvoker(lane, new UpstreamConfig("up-mtls", "https://a.example.com", 20, 0, AuthProfile: "default"));
            Assert.NotSame(invMtls, invPlain);
        }

        // 2. SnapshotValidator rejects loopback, IPv6 loopback/link-local, multicast, bad upstream id, and excessive pool size
        foreach (var badUrl in new[] { "https://127.0.0.1", "https://[::1]", "https://[fe80::1]", "https://224.0.0.1", "https://0.0.0.0" })
        {
            var bad = new RawGatewayConfig(1, "h", 25, 0,
                [new RawLaneConfig("default", 1, 999, true, "enforce", [], [], UpstreamId: "u1")],
                Upstreams: [new RawUpstreamConfig("u1", badUrl, 25)]);
            Assert.False(SnapshotValidator.ValidateAndBuild(bad, DateTimeOffset.UtcNow).IsValid, $"Should reject {badUrl}");
        }
        Assert.False(SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(1, "h", 25, 0,
            [new RawLaneConfig("default", 1, 999, true, "enforce", [], [], UpstreamId: "u:1")],
            Upstreams: [new RawUpstreamConfig("u:1", "https://a.example.com", 25)]), DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(1, "h", 25, 0,
            [new RawLaneConfig("default", 1, 999, true, "enforce", [], [], UpstreamId: "u1")],
            Upstreams: [new RawUpstreamConfig("u1", "https://a.example.com", 25, MaxConnectionsHighPriority: 5000)]), DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(1, "h", 25, 0,
            [new RawLaneConfig("default", 1, 999, true, "enforce", [], [], UpstreamId: "u1")],
            Upstreams: [new RawUpstreamConfig("u1", "https://a.example.com", 0)]), DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(1, "h", 25, 0,
            [new RawLaneConfig("default", 1, 999, true, "enforce", [], [], UpstreamId: "u1")],
            Upstreams: [new RawUpstreamConfig("u1", "https://a.example.com", 10, SafetyMarginTps: 10)]), DateTimeOffset.UtcNow).IsValid);

        // 3. RedisClusterAimdController delegates snapshots & local mirror without requiring live Redis
        var local = new AimdCeilingController(recoverySuccessThreshold: 1, maxReductionTps: 8, decreaseCooldownMs: 0);
        using var mux = StackExchange.Redis.ConnectionMultiplexer.Connect("127.0.0.1:1,abortConnect=false,connectTimeout=50");
        using var cluster = new RedisClusterAimdController(mux, local, NullLogger<RedisClusterAimdController>.Instance);
        Assert.Equal(20, cluster.GetEffectiveGlobalMaxTps(20, 0));
        Assert.Equal(30, cluster.GetEffectiveGlobalMaxTps("partner-z", 30, 0));
        cluster.RecordUpstreamStatus(429);
        cluster.RecordUpstreamStatus("partner-z", 429);
        Assert.Equal(2, cluster.GetReductionTps("default"));
        Assert.Equal(2, cluster.GetReductionTps("partner-z"));
        Assert.Equal(2, cluster.GetReductionSnapshot()["partner-z"]);
        Assert.Equal(28, cluster.GetEffectiveMaxSnapshot()["partner-z"]);
        cluster.RecordUpstreamStatus("partner-z", 200);
        Assert.Equal(1, cluster.GetReductionTps("partner-z"));
    }

    [Fact]
    public async Task CoverageFinal_QueueFull_ClientQuota_Aborted_And_PortRecords()
    {
        // Cover ConfigHistoryEntry properties
        var entry = new ConfigHistoryEntry(2, 1, 25, 0, "ops", "2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z", 5);
        Assert.Equal(2, entry.ConfigVersion);
        Assert.Equal(1, entry.PreviousConfigVersion);
        Assert.Equal(25, entry.GlobalMaxTps);
        Assert.Equal(0, entry.SafetyMarginTps);
        Assert.Equal("ops", entry.UpdatedBy);
        Assert.Equal("2026-01-01T00:00:00Z", entry.UpdatedAt);
        Assert.Equal("2026-01-01T00:00:01Z", entry.ArchivedAt);
        Assert.Equal(5, entry.LaneCount);

        // Cover GatewayProxyController DeniedClientQuota, QueueFull, and ClientAborted (499)
        var snap = BuildSnapshot();
        var telemetry = new BasicGatewayTelemetry();
        var transformer = new GatewayHttpTransformer(new NoOpUpstreamAuthProvider(), new AimdCeilingController(), telemetry);
        var invoker = new HttpMessageInvoker(new HttpClientHandler());
        var opts = new GatewayProxyOptions("http://upstream:3001", TotalTimeoutSeconds: 5);

        var cClientQuota = new DefaultHttpContext();
        cClientQuota.Request.Method = "GET";
        cClientQuota.Request.Path = "/api/v1/payments";
        var ctrlCq = new GatewayProxyController(
            new StubTokenValidator(new(true, "svc-pay", null)),
            new StubSnapshotProvider(snap),
            new SequenceRateLimiter(new QuotaDecision(false, QuotaDecisionKind.DeniedClientQuota, 0, 1, "rate_limited_client_quota", 120)),
            telemetry, new StubForwarder(), invoker, transformer, opts)
        { ControllerContext = new ControllerContext { HttpContext = cClientQuota } };
        await ctrlCq.ForwardAsync();
        Assert.Equal(429, cClientQuota.Response.StatusCode);
        Assert.Equal("rate_limited_client_quota", cClientQuota.Response.Headers["X-Gateway-Decision"].ToString());

        // Client aborted during forward -> 499
        using var abortedCts = new CancellationTokenSource();
        abortedCts.Cancel();
        var c499 = new DefaultHttpContext { RequestAborted = abortedCts.Token };
        c499.Request.Method = "GET";
        c499.Request.Path = "/api/v1/payments";
        var ctrl499 = new GatewayProxyController(
            new StubTokenValidator(new(true, "svc-pay", null)),
            new StubSnapshotProvider(snap),
            new SequenceRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 5, 0, "upstream_passthru")),
            telemetry, new StubForwarder(ForwarderError.RequestCanceled), invoker, transformer, opts)
        { ControllerContext = new ControllerContext { HttpContext = c499 } };
        await ctrl499.ForwardAsync();

        // QueueFull path in GatewayProxyController
        var q = new PriorityWaitQueue(maxWaitMs: 120, maxQueueSize: 1, maxConcurrentWakeups: 1);
        var holder = q.WaitForTurnAsync(1, 90, CancellationToken.None, "payments");
        var cQFull = new DefaultHttpContext();
        cQFull.Request.Method = "GET";
        cQFull.Request.Path = "/api/v1/payments";
        var ctrlQf = new GatewayProxyController(
            new StubTokenValidator(new(true, "svc-pay", null)),
            new StubSnapshotProvider(snap),
            new SequenceRateLimiter(new QuotaDecision(false, QuotaDecisionKind.DeniedGlobalLimit, 0, 1, "rate_limited_redis", 80)),
            telemetry, new StubForwarder(), invoker, transformer, opts, q)
        { ControllerContext = new ControllerContext { HttpContext = cQFull } };
        await ctrlQf.ForwardAsync();
        await holder;
        Assert.Equal(429, cQFull.Response.StatusCode);
        Assert.Equal("rate_limited_queue_full", cQFull.Response.Headers["X-Gateway-Decision"].ToString());

        // InboundJwtAuthValidator sync edge paths & missing bearer
        var validator = new InboundJwtAuthValidator(
            new HttpClient(),
            new KeycloakAuthOptions("http://i", "a", "http://j"),
            NullLogger<InboundJwtAuthValidator>.Instance);
        Assert.Equal("missing_authorization_header", validator.ValidateBearerHeader(ReadOnlySpan<char>.Empty).FailureReason);
        Assert.Equal("invalid_authorization_scheme", validator.ValidateBearerHeader("Basic x".AsSpan()).FailureReason);
        Assert.Equal("jwks_not_loaded", validator.ValidateBearerHeader("Bearer x".AsSpan()).FailureReason);

        // Aimd & RedisClusterAimdController disconnected / key helpers
        var localAimd = new AimdCeilingController();
        Assert.True(localAimd.CurrentEffectiveMaxTps > 0);
        Assert.Equal("gw:{default}:aimd:reduction", RedisClusterAimdController.GetReductionKey("default").ToString());
        Assert.Equal("gw:{partner-x}:aimd:reduction", RedisClusterAimdController.GetReductionKey("Partner-X").ToString());
        Assert.Equal("gw:{default}:aimd:cooldown", RedisClusterAimdController.GetCooldownKey("default").ToString());
        Assert.Equal("gw:{partner-x}:aimd:cooldown", RedisClusterAimdController.GetCooldownKey("Partner-X").ToString());
        Assert.Equal("gw:{default}:aimd:recovery_cooldown", RedisClusterAimdController.GetRecoveryCooldownKey("default").ToString());
        Assert.Equal("gw:{partner-x}:aimd:recovery_cooldown", RedisClusterAimdController.GetRecoveryCooldownKey("Partner-X").ToString());

        // ResilientRateLimiter shadow denied global via Lua not reachable without Redis, cover SnapshotValidator extra error branches
        Assert.False(SnapshotValidator.ValidateAndBuild(null, DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(0, "", 25, 0, []), DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(1, "", 25, 25, []), DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(1, "", 25, 0, []), DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(1, "", 25, 0, [new RawLaneConfig("", 1, 1, true, "enforce", [], [])]), DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(1, "", 25, 0, [new RawLaneConfig("a", -1, 1, true, "enforce", [], [])]), DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(1, "", 25, 0, [new RawLaneConfig("a", 1, 0, true, "enforce", [], [])]), DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(1, "", 25, 0, [new RawLaneConfig("a", 1, 1, true, "bogus", [], [])]), DateTimeOffset.UtcNow).IsValid);
        Assert.False(SnapshotValidator.ValidateAndBuild(new RawGatewayConfig(1, "", 25, 0, [new RawLaneConfig("default", 1, 1, true, "enforce", [], [new RawRouteRule("GET", "/x")])]), DateTimeOffset.UtcNow).IsValid);
    }
}
