using System.Net;
using Gateway.Api.Controllers;
using Gateway.Application.Ports;
using Gateway.Domain.Models;
using Gateway.Domain.Validation;
using Gateway.Infrastructure.Auth;
using Gateway.Infrastructure.Config;
using Gateway.Infrastructure.Resilience;
using Gateway.Infrastructure.Telemetry;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Bson;
using MongoDB.Driver;
using Yarp.ReverseProxy.Forwarder;

namespace Gateway.UnitTests;

public sealed class GatewayApiAndWorkersTests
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
        public ValueTask<ForwarderError> SendAsync(
            HttpContext context,
            string destinationPrefix,
            HttpMessageInvoker httpClient,
            ForwarderRequestConfig requestConfig,
            HttpTransformer transformer,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(errorToReturn);

        public ValueTask<ForwarderError> SendAsync(
            HttpContext context,
            string destinationPrefix,
            HttpMessageInvoker httpClient,
            ForwarderRequestConfig requestConfig,
            HttpTransformer transformer) =>
            ValueTask.FromResult(errorToReturn);
    }

    private sealed class StubReplicaDiscovery(int count = 1) : IReplicaDiscovery
    {
        public int GetActiveReplicaCount() => count;
    }

    private static GatewaySnapshot BuildSnapshot(bool paymentsEnabled = true)
    {
        var raw = new RawGatewayConfig(
            ConfigVersion: 2,
            ConfigHash: "hash-v2",
            GlobalMaxTps: 25,
            SafetyMarginTps: 0,
            Lanes:
            [
                new RawLaneConfig("payments", 10, 1, paymentsEnabled, "enforce", ["svc-payments-client"],
                    [new RawRouteRule("POST", "/api/v1/payments"), new RawRouteRule("GET", "/api/v1/payments")]),
                new RawLaneConfig("default", 2, 999, true, "enforce", [], [])
            ],
            PreviousConfigVersion: 1,
            UpdatedBy: "pm-portal",
            UpdatedAt: "2026-12-25T10:00:00Z");

        return SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow).Snapshot!;
    }

    private static GatewayProxyController CreateProxyController(
        ITokenValidator tokenValidator,
        ISnapshotProvider snapshotProvider,
        IRateLimiter rateLimiter,
        HttpContext httpContext,
        IHttpForwarder? forwarder = null,
        IAimdController? aimd = null,
        bool allowSimulateHeaders = false)
    {
        var effectiveAimd = aimd ?? new AimdCeilingController();
        var telemetry = new BasicGatewayTelemetry();
        var transformer = new GatewayHttpTransformer(new NoOpUpstreamAuthProvider(), effectiveAimd, telemetry, allowSimulateHeaders);
        var options = new GatewayProxyOptions("http://upstream:3001", allowSimulateHeaders, TotalTimeoutSeconds: 5);

        return new GatewayProxyController(
            tokenValidator,
            snapshotProvider,
            rateLimiter,
            telemetry,
            forwarder ?? new StubForwarder(),
            new HttpMessageInvoker(new HttpClientHandler()),
            transformer,
            options)
        {
            ControllerContext = new ControllerContext { HttpContext = httpContext }
        };
    }

    [Theory]
    [InlineData("/health", true)]
    [InlineData("/health/live", true)]
    [InlineData("/metrics", true)]
    [InlineData("/_internal/status", true)]
    [InlineData("/swagger/index.html", true)]
    [InlineData("/healthcare", false)]
    [InlineData("/metrics-report", false)]
    [InlineData("/swagger-export", false)]
    public void IsOperationalPath_Should_Enforce_Segment_Boundaries(string path, bool expected)
    {
        Assert.Equal(expected, GatewayProxyController.IsOperationalPath(path));
    }

    [Theory]
    [InlineData("//api/v1/orders", true)]
    [InlineData("/api/v1/../secrets", true)]
    [InlineData("/api/v1/./orders", true)]
    [InlineData("/api/v1/orders;jsessionid=1", true)]
    [InlineData("/api/v1/%2f/orders", true)]
    [InlineData("/api/v1/orders/123", false)]
    public void HasUnsafePathSyntax_Should_Detect_NonCanonical_Paths(string path, bool expected)
    {
        Assert.Equal(expected, GatewayProxyController.HasUnsafePathSyntax(path));
    }

    [Fact]
    public async Task ForwardAsync_Should_Return_400_On_DoubleSlash_Path_And_Echo_Safe_CorrelationId()
    {
        var ctx = new DefaultHttpContext();
        ctx.Request.Method = "GET";
        ctx.Request.Path = "//metrics/reset";
        ctx.Request.Headers["X-Correlation-Id"] = "trace-ok-123";

        var controller = CreateProxyController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-payments-client", null)),
            new StubSnapshotProvider(BuildSnapshot()),
            new StubRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 10, 0, "upstream_passthru")),
            ctx);

        await controller.ForwardAsync();

        Assert.Equal(StatusCodes.Status400BadRequest, ctx.Response.StatusCode);
        Assert.Equal("trace-ok-123", ctx.Response.Headers["X-Correlation-Id"].ToString());
    }

    [Fact]
    public async Task ForwardAsync_Should_Return_503_When_Jwks_Not_Loaded()
    {
        var ctx = new DefaultHttpContext();
        ctx.Request.Method = "GET";
        ctx.Request.Path = "/api/v1/payments";

        var controller = CreateProxyController(
            new StubTokenValidator(new TokenValidationOutcome(false, null, "jwks_not_loaded"), initialized: false),
            new StubSnapshotProvider(BuildSnapshot()),
            new StubRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 10, 0, "upstream_passthru")),
            ctx);

        await controller.ForwardAsync();

        Assert.Equal(StatusCodes.Status503ServiceUnavailable, ctx.Response.StatusCode);
        Assert.False(string.IsNullOrEmpty(ctx.Response.Headers["X-Correlation-Id"].ToString()));
    }

    [Fact]
    public async Task ForwardAsync_Should_Return_405_On_Unmapped_Verb_For_Protected_Prefix()
    {
        var ctx = new DefaultHttpContext();
        ctx.Request.Method = "DELETE";
        ctx.Request.Path = "/api/v1/payments/123";

        var controller = CreateProxyController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-customers-client", null)),
            new StubSnapshotProvider(BuildSnapshot()),
            new StubRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 10, 0, "upstream_passthru")),
            ctx);

        await controller.ForwardAsync();

        Assert.Equal(StatusCodes.Status405MethodNotAllowed, ctx.Response.StatusCode);
    }

    [Fact]
    public async Task ForwardAsync_Should_Enforce_KillSwitch_503_Before_Authz_403()
    {
        var ctx = new DefaultHttpContext();
        ctx.Request.Method = "POST";
        ctx.Request.Path = "/api/v1/payments";

        var controller = CreateProxyController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-customers-client", null)),
            new StubSnapshotProvider(BuildSnapshot(paymentsEnabled: false)),
            new StubRateLimiter(new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 10, 0, "upstream_passthru")),
            ctx);

        await controller.ForwardAsync();

        Assert.Equal(StatusCodes.Status503ServiceUnavailable, ctx.Response.StatusCode);
        Assert.Equal("lane_disabled", ctx.Response.Headers["X-Gateway-Decision"].ToString());
    }

    [Fact]
    public async Task ForwardAsync_Should_Include_XRetryAfterMs_On_429()
    {
        var ctx = new DefaultHttpContext();
        ctx.Request.Method = "POST";
        ctx.Request.Path = "/api/v1/payments";

        var controller = CreateProxyController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-payments-client", null)),
            new StubSnapshotProvider(BuildSnapshot()),
            new StubRateLimiter(new QuotaDecision(false, QuotaDecisionKind.DeniedGlobalLimit, 0, 1, "rate_limited_redis", RetryAfterMs: 240)),
            ctx);

        await controller.ForwardAsync();

        Assert.Equal(StatusCodes.Status429TooManyRequests, ctx.Response.StatusCode);
        Assert.Equal("1", ctx.Response.Headers["Retry-After"].ToString());
        Assert.Equal("240", ctx.Response.Headers["X-Retry-After-Ms"].ToString());
    }

    [Fact]
    public async Task GatewayHttpTransformer_Should_Strip_Untrusted_Headers_And_Skip_Aimd_For_Shadow()
    {
        var aimd = new AimdCeilingController();
        var transformer = new GatewayHttpTransformer(
            new NoOpUpstreamAuthProvider(),
            aimd,
            new BasicGatewayTelemetry(),
            allowSimulateHeaders: false);

        var ctx = new DefaultHttpContext();
        ctx.Request.Headers.Authorization = "Bearer secret";
        ctx.Request.Headers.Cookie = "sid=abc";
        ctx.Request.Headers["X-Forwarded-For"] = "1.2.3.4";
        ctx.Request.Headers["X-Simulate-Status"] = "429";
        ctx.Items[GatewayHttpTransformer.CorrelationIdItemKey] = "corr-1";
        ctx.Items[GatewayHttpTransformer.LaneItemKey] = BuildSnapshot().LanesById["payments"];
        ctx.Items[GatewayHttpTransformer.IsShadowLaneItemKey] = GatewayHttpTransformer.BoxedTrue;
        ctx.Items[GatewayHttpTransformer.IsShadowDecisionItemKey] = GatewayHttpTransformer.BoxedTrue;

        var proxyReq = new HttpRequestMessage(HttpMethod.Get, "http://upstream:3001/api/v1/payments");
        await transformer.TransformRequestAsync(ctx, proxyReq, "http://upstream:3001", CancellationToken.None);

        Assert.False(proxyReq.Headers.Contains("Authorization"));
        Assert.False(proxyReq.Headers.Contains("Cookie"));
        Assert.False(proxyReq.Headers.Contains("X-Forwarded-For"));
        Assert.False(proxyReq.Headers.Contains("X-Simulate-Status"));
        Assert.Equal("corr-1", proxyReq.Headers.GetValues("X-Correlation-Id").First());

        var proxyResp = new HttpResponseMessage(HttpStatusCode.TooManyRequests);
        proxyResp.Headers.TryAddWithoutValidation("Set-Cookie", "evil=1");
        proxyResp.Headers.TryAddWithoutValidation("Server", "secret-server");
        await transformer.TransformResponseAsync(ctx, proxyResp, CancellationToken.None);

        Assert.False(ctx.Response.Headers.ContainsKey("Set-Cookie"));
        Assert.False(ctx.Response.Headers.ContainsKey("Server"));
        Assert.Equal("would_rate_limit", ctx.Response.Headers["X-Gateway-Decision"].ToString());
        Assert.Equal(0, aimd.CurrentReductionTps);
    }

    [Fact]
    public async Task InternalDiagnosticsController_Should_Enforce_Ops_ClientId_And_Hide_401_Reason()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection().Build();
        var snap = BuildSnapshot();

        var unauthCtx = new DefaultHttpContext();
        var unauthCtrl = new InternalDiagnosticsController(
            new StubTokenValidator(new TokenValidationOutcome(false, null, "invalid_token:SecurityTokenMalformedException")),
            new StubSnapshotProvider(snap),
            new LockFreeCircuitBreaker(),
            new AimdCeilingController(),
            new StubReplicaDiscovery(),
            config)
        { ControllerContext = new ControllerContext { HttpContext = unauthCtx } };

        var unauthResult = Assert.IsType<UnauthorizedObjectResult>(await unauthCtrl.GetStatusAsync(CancellationToken.None));
        Assert.DoesNotContain("SecurityTokenMalformedException", unauthResult.Value?.ToString() ?? string.Empty);

        var forbiddenCtrl = new InternalDiagnosticsController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-customers-client", null)),
            new StubSnapshotProvider(snap),
            new LockFreeCircuitBreaker(),
            new AimdCeilingController(),
            new StubReplicaDiscovery(),
            config)
        { ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() } };

        var forbiddenStatus = Assert.IsType<ObjectResult>(await forbiddenCtrl.GetSnapshotAsync(CancellationToken.None));
        Assert.Equal(StatusCodes.Status403Forbidden, forbiddenStatus.StatusCode);

        var okCtrl = new InternalDiagnosticsController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-readonly-ops", null)),
            new StubSnapshotProvider(snap),
            new LockFreeCircuitBreaker(),
            new AimdCeilingController(),
            new StubReplicaDiscovery(),
            config)
        { ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() } };

        var okSnap = Assert.IsType<OkObjectResult>(await okCtrl.GetSnapshotAsync(CancellationToken.None));
        Assert.NotNull(okSnap.Value);
    }

    [Fact]
    public void HealthController_Should_Report_Ready_Only_When_Both_Dependencies_Initialized()
    {
        var notReady = new HealthController(
            new StubSnapshotProvider(null),
            new StubTokenValidator(new TokenValidationOutcome(false, null, "jwks_not_loaded"), initialized: false));
        var r503 = Assert.IsType<ObjectResult>(notReady.Ready());
        Assert.Equal(StatusCodes.Status503ServiceUnavailable, r503.StatusCode);

        var ready = new HealthController(
            new StubSnapshotProvider(BuildSnapshot()),
            new StubTokenValidator(new TokenValidationOutcome(true, "svc", null), initialized: true));
        Assert.IsType<OkObjectResult>(ready.Ready());
        Assert.IsType<OkObjectResult>(ready.Live());
    }

    [Fact]
    public void MongoConfigSyncWorker_TryMapBsonToRaw_Should_Reject_String_Enabled_Field()
    {
        var worker = new MongoConfigSyncWorker(
            new MongoClient("mongodb://127.0.0.1:27017"),
            new MongoConfigOptions("mongodb://127.0.0.1:27017", "gateway_db", "gateway_configs"),
            new BasicGatewayTelemetry(),
            NullLogger<MongoConfigSyncWorker>.Instance);

        var badDoc = new BsonDocument
        {
            { "configVersion", 2 },
            { "globalMaxTps", 25 },
            { "lanes", new BsonArray
                {
                    new BsonDocument
                    {
                        { "id", "payments" },
                        { "baseTps", 8 },
                        { "priority", 1 },
                        { "enabled", "true" } // string em vez de boolean!
                    },
                    new BsonDocument
                    {
                        { "id", "default" },
                        { "baseTps", 2 },
                        { "priority", 999 },
                        { "enabled", true }
                    }
                }
            }
        };

        var ok = worker.TryMapBsonToRaw(badDoc, "h", out _, out var error);
        Assert.False(ok);
        Assert.Contains("enabled", error);
        Assert.Contains("boolean", error);
    }

    [Fact]
    public void GatewayTelemetry_Should_Record_All_Metrics_Without_Throwing()
    {
        using var telemetry = new GatewayTelemetry(new LockFreeCircuitBreaker(), new AimdCeilingController());
        telemetry.RecordRequest("payments", 200, "upstream_passthru", 1.25);
        telemetry.RecordBorrowedQuota("payments");
        telemetry.RecordAuthFailure("invalid_signature");
        telemetry.RecordSnapshotReloadFailure("validation_failed");
        telemetry.RecordUpstreamDuration("payments", 200, 0.8);
        telemetry.RecordUpstreamRateLimitRemaining("payments", 10);
    }
}
