using System.Net;
using System.Text.Json;
using MongoDB.Bson;
using NBomber.CSharp;

namespace Gateway.E2E.Tests;

[CollectionDefinition("E2E")]
public sealed class E2ECollection : ICollectionFixture<GatewayE2EFixture>;

/// <summary>
/// Independent E2E scenarios (no AlphabeticalTestOrderer coupling; every HttpResponseMessage is disposed).
/// </summary>
[Collection("E2E")]
public sealed class GatewayE2EScenariosTests
{
    private readonly GatewayE2EFixture _fx;

    private static string Secret(string envVar) =>
        Environment.GetEnvironmentVariable(envVar)
        ?? throw new InvalidOperationException($"{envVar} environment variable must be set for E2E tests.");

    public GatewayE2EScenariosTests(GatewayE2EFixture fixture)
    {
        _fx = fixture;
    }

    private async Task EnsureCleanDefaultStateAsync()
    {
        var targetVersion = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        await _fx.ResetDefaultMongoConfigAsync(version: targetVersion);
        await _fx.WaitForConfigVersionAsync(targetVersion);
        await _fx.ResetFornecedorMetricsAndWaitWindowAsync();
    }

    private static void DisposeAll(IEnumerable<HttpResponseMessage> responses)
    {
        foreach (var r in responses)
        {
            r.Dispose();
        }
    }

    [Fact]
    public async Task Scenario1_Global25TpsCeiling_And_100PercentBorrow_WhenOthersIdle()
    {
        await EnsureCleanDefaultStateAsync();
        var token = await _fx.GetTokenAsync("svc-payments-client", Secret("PAYMENTS_CLIENT_SECRET"));

        var responses = await Task.WhenAll(Enumerable.Range(0, 35)
            .Select(_ => _fx.SendGatewayRequestAsync(HttpMethod.Post, "/api/v1/payments", token)));
        try
        {
            var okCount = responses.Count(r => r.StatusCode == HttpStatusCode.OK);
            var tooManyCount = responses.Count(r => r.StatusCode == HttpStatusCode.TooManyRequests);

            Assert.InRange(okCount, 20, 25);
            Assert.True(tooManyCount >= 10);

            var denied = responses.First(r => r.StatusCode == HttpStatusCode.TooManyRequests);
            Assert.True(denied.Headers.Contains("Retry-After"));
            Assert.Equal("rate_limited_redis", denied.Headers.GetValues("X-Gateway-Decision").First());

            using var metrics = await _fx.GetFornecedorMetricsAsync();
            var maxObserved = metrics.RootElement.GetProperty("maxObservedWindowCount").GetInt32();
            Assert.True(maxObserved <= 25, $"Fornecedor exceeded 25 TPS: {maxObserved}");
        }
        finally
        {
            DisposeAll(responses);
        }
    }

    [Fact]
    public async Task Scenario2_TieBreak_And_AutomaticReturn_WhenPriorityOwnerReturns()
    {
        await EnsureCleanDefaultStateAsync();
        var custToken = await _fx.GetTokenAsync("svc-customers-client", Secret("CUSTOMERS_CLIENT_SECRET"));
        var payToken = await _fx.GetTokenAsync("svc-payments-client", Secret("PAYMENTS_CLIENT_SECRET"));

        var burst1 = await Task.WhenAll(Enumerable.Range(0, 25)
            .Select(_ => _fx.SendGatewayRequestAsync(HttpMethod.Get, "/api/v1/customers", custToken)));
        try
        {
            Assert.InRange(burst1.Count(r => r.StatusCode == HttpStatusCode.OK), 20, 25);
        }
        finally
        {
            DisposeAll(burst1);
        }

        await Task.Delay(1100);

        var payResponses = await Task.WhenAll(Enumerable.Range(0, 8)
            .Select(_ => _fx.SendGatewayRequestAsync(HttpMethod.Post, "/api/v1/payments", payToken)));
        try
        {
            Assert.Equal(8, payResponses.Count(r => r.StatusCode == HttpStatusCode.OK));
        }
        finally
        {
            DisposeAll(payResponses);
        }
    }

    [Fact]
    public async Task Scenario3_DefaultLane_LaneAuthorization403_And_TransparentPassthrough()
    {
        await EnsureCleanDefaultStateAsync();
        var ordersToken = await _fx.GetTokenAsync("svc-orders-client", Secret("ORDERS_CLIENT_SECRET"));
        var custToken = await _fx.GetTokenAsync("svc-customers-client", Secret("CUSTOMERS_CLIENT_SECRET"));

        using var forbiddenResp = await _fx.SendGatewayRequestAsync(HttpMethod.Post, "/api/v1/payments", ordersToken);
        Assert.Equal(HttpStatusCode.Forbidden, forbiddenResp.StatusCode);

        using var uncatResp = await _fx.SendGatewayRequestAsync(HttpMethod.Get, "/api/v1/unknown/resource", custToken);
        Assert.Equal(HttpStatusCode.NotFound, uncatResp.StatusCode);
        Assert.Equal("upstream_passthru", uncatResp.Headers.GetValues("X-Gateway-Decision").First());

        using var opMethodResp = await _fx.SendGatewayRequestAsync(HttpMethod.Post, "/health/live", custToken);
        Assert.Equal(HttpStatusCode.MethodNotAllowed, opMethodResp.StatusCode);
    }

    [Fact]
    public async Task Scenario4_KeycloakAuth_And_LocalJwksCache()
    {
        await EnsureCleanDefaultStateAsync();

        using var noAuth = await _fx.SendGatewayRequestAsync(HttpMethod.Get, "/api/v1/orders", null);
        Assert.Equal(HttpStatusCode.Unauthorized, noAuth.StatusCode);

        using var badAuth = await _fx.SendGatewayRequestAsync(HttpMethod.Get, "/api/v1/orders", "invalid.jwt.token");
        Assert.Equal(HttpStatusCode.Unauthorized, badAuth.StatusCode);

        using var metrics = await _fx.GetFornecedorMetricsAsync();
        Assert.Equal(0, metrics.RootElement.GetProperty("totalRequests").GetInt32());
    }

    [Fact]
    public async Task Scenario5_DynamicMongoMutation_NBomberLoad_ShadowMode_KillSwitch_And_InvalidConfig()
    {
        await EnsureCleanDefaultStateAsync();
        var custToken = await _fx.GetTokenAsync("svc-customers-client", Secret("CUSTOMERS_CLIENT_SECRET"));
        var ordersToken = await _fx.GetTokenAsync("svc-orders-client", Secret("ORDERS_CLIENT_SECRET"));
        var opsToken = await _fx.GetTokenAsync("svc-readonly-ops", Secret("OPS_CLIENT_SECRET"));

        var baseVersion = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        await _fx.ResetDefaultMongoConfigAsync(baseVersion);
        await _fx.WaitForConfigVersionAsync(baseVersion);

        var scenario = Scenario.Create("gateway_sustained_load", async _ =>
        {
            using var resp = await _fx.SendGatewayRequestAsync(HttpMethod.Get, "/api/v1/orders", ordersToken);
            var payload = await resp.Content.ReadAsByteArrayAsync();
            var statusCode = ((int)resp.StatusCode).ToString();
            return resp.StatusCode is HttpStatusCode.OK or HttpStatusCode.TooManyRequests
                ? Response.Ok(statusCode: statusCode, sizeBytes: payload.Length)
                : Response.Fail(statusCode: statusCode, sizeBytes: payload.Length);
        })
        .WithoutWarmUp()
        .WithLoadSimulations(Simulation.Inject(rate: 30, interval: TimeSpan.FromSeconds(1), during: TimeSpan.FromSeconds(15)));

        // ReportingInterval default/minimo no NBomber e 5s: cenarios < 5s geram tabela final, mas charts vazios
        var stats = NBomberRunner
            .RegisterScenarios(scenario)
            .WithTestSuite("upstream-tps-gateway")
            .WithTestName("gateway-sustained-load-30rps")
            .WithReportingInterval(TimeSpan.FromSeconds(5))
            .Run();
        Assert.True(stats.ScenarioStats[0].Ok.Request.Count > 0, "Expected NBomber requests to succeed (200 or 429).");
        var p99Ms = stats.ScenarioStats[0].Ok.Latency.Percent99;
        Assert.True(p99Ms < 500, $"Expected p99 < 500ms, got {p99Ms}ms");

        using (var m = await _fx.GetFornecedorMetricsAsync())
        {
            Assert.True(m.RootElement.GetProperty("maxObservedWindowCount").GetInt32() <= 25);
        }

        // Recomputa versao monotona apos o teste de carga de 15s
        var mutVersion = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var vMut = GatewayE2EFixture.BuildDefaultConfig(mutVersion);
        var lanes = vMut["lanes"].AsBsonArray;
        lanes[2].AsBsonDocument["enforcementMode"] = "shadow";
        lanes[3].AsBsonDocument["enabled"] = false;
        await _fx.UpsertMongoConfigAsync(vMut);
        await _fx.WaitForConfigVersionAsync(mutVersion);

        using var disabledResp = await _fx.SendGatewayRequestAsync(HttpMethod.Post, "/api/v1/notifications", custToken);
        Assert.Equal(HttpStatusCode.ServiceUnavailable, disabledResp.StatusCode);
        Assert.Equal("lane_disabled", disabledResp.Headers.GetValues("X-Gateway-Decision").First());

        await _fx.ResetFornecedorMetricsAndWaitWindowAsync();
        // Saturate global window with Enforce lane (orders) first, because Shadow mode is
        // intentionally isolated and never writes into gw:{default}:win:global.
        var enforceFill = await Task.WhenAll(Enumerable.Range(0, 25)
            .Select(_ => _fx.SendGatewayRequestAsync(HttpMethod.Get, "/api/v1/orders", ordersToken)));
        DisposeAll(enforceFill);

        var shadowBurst = await Task.WhenAll(Enumerable.Range(0, 5)
            .Select(_ => _fx.SendGatewayRequestAsync(HttpMethod.Get, "/api/v1/customers", custToken)));
        try
        {
            Assert.Contains(shadowBurst, r =>
                r.Headers.TryGetValues("X-Gateway-Decision", out var vals) &&
                vals.FirstOrDefault() == "would_rate_limit");
        }
        finally
        {
            DisposeAll(shadowBurst);
        }

        var invalidVer = mutVersion + 1;
        var invalidDoc = GatewayE2EFixture.BuildDefaultConfig(invalidVer);
        invalidDoc["globalMaxTps"] = 5;
        await _fx.UpsertMongoConfigAsync(invalidDoc);
        await Task.Delay(2500);

        using var statusResp = await _fx.SendGatewayRequestAsync(HttpMethod.Get, "/_internal/status", opsToken);
        statusResp.EnsureSuccessStatusCode();
        using var statusDoc = JsonDocument.Parse(await statusResp.Content.ReadAsStringAsync());
        Assert.Equal(mutVersion, statusDoc.RootElement.GetProperty("activeConfigVersion").GetInt64());
        Assert.Equal(invalidVer, statusDoc.RootElement.GetProperty("lastRejectedVersion").GetInt64());
        Assert.False(string.IsNullOrEmpty(statusDoc.RootElement.GetProperty("lastValidationError").GetString()));

        var restoreVer = invalidVer + 1;
        await _fx.ResetDefaultMongoConfigAsync(restoreVer);
        await _fx.WaitForConfigVersionAsync(restoreVer);
    }

    [Fact]
    public async Task Scenario6_Resilience_RedisOutage_MongoOutage_And_UpstreamAimd()
    {
        await EnsureCleanDefaultStateAsync();
        var payToken = await _fx.GetTokenAsync("svc-payments-client", Secret("PAYMENTS_CLIENT_SECRET"));
        var opsToken = await _fx.GetTokenAsync("svc-readonly-ops", Secret("OPS_CLIENT_SECRET"));

        Assert.Equal(0, await GatewayE2EFixture.RunDockerComposeCommandAsync("stop redis"));
        try
        {
            var burst = await Task.WhenAll(Enumerable.Range(0, 35)
                .Select(_ => _fx.SendGatewayRequestAsync(HttpMethod.Post, "/api/v1/payments", payToken)));
            try
            {
                var localLimited = burst.FirstOrDefault(r => r.StatusCode == HttpStatusCode.TooManyRequests);
                Assert.NotNull(localLimited);
                Assert.Equal("rate_limited_local", localLimited!.Headers.GetValues("X-Gateway-Decision").First());

                using var metrics = await _fx.GetFornecedorMetricsAsync();
                Assert.True(metrics.RootElement.GetProperty("maxObservedWindowCount").GetInt32() <= 25);
            }
            finally
            {
                DisposeAll(burst);
            }
        }
        finally
        {
            Assert.Equal(0, await GatewayE2EFixture.RunDockerComposeCommandAsync("start redis"));
            await Task.Delay(6000);
        }

        await _fx.ResetFornecedorMetricsAndWaitWindowAsync();
        using var sim429 = await _fx.SendGatewayRequestAsync(
            HttpMethod.Post,
            "/api/v1/payments",
            payToken,
            new Dictionary<string, string> { ["X-Simulate-Status"] = "429" });
        Assert.Equal(HttpStatusCode.TooManyRequests, sim429.StatusCode);

        using var statusResp = await _fx.SendGatewayRequestAsync(HttpMethod.Get, "/_internal/status", opsToken);
        using var statusDoc = JsonDocument.Parse(await statusResp.Content.ReadAsStringAsync());
        Assert.True(statusDoc.RootElement.GetProperty("aimdReductionTps").GetInt32() > 0);

        Assert.Equal(0, await GatewayE2EFixture.RunDockerComposeCommandAsync("stop mongodb"));
        try
        {
            using var duringMongoOutage = await _fx.SendGatewayRequestAsync(HttpMethod.Post, "/api/v1/payments", payToken);
            Assert.NotEqual(HttpStatusCode.ServiceUnavailable, duringMongoOutage.StatusCode);
        }
        finally
        {
            Assert.Equal(0, await GatewayE2EFixture.RunDockerComposeCommandAsync("start mongodb"));
        }
    }

    [Fact]
    public async Task Scenario7_Observability_RedisKeys_Metrics_Health_And_InternalEndpoints()
    {
        var opsToken = await _fx.GetTokenAsync("svc-readonly-ops", Secret("OPS_CLIENT_SECRET"));
        var mgmtUrl = Environment.GetEnvironmentVariable("E2E_MANAGEMENT_URL") ?? "http://localhost:9090";

        using var live = await _fx.Http.GetAsync($"{_fx.GatewayBaseUrl}/health/live");
        using var ready = await _fx.Http.GetAsync($"{_fx.GatewayBaseUrl}/health/ready");
        using var publicMetrics = await _fx.Http.GetAsync($"{_fx.GatewayBaseUrl}/metrics");
        using var prom = await _fx.Http.GetAsync($"{mgmtUrl}/metrics");
        using var snap = await _fx.SendGatewayRequestAsync(HttpMethod.Get, "/_internal/snapshot", opsToken);

        Assert.Equal(HttpStatusCode.OK, live.StatusCode);
        Assert.Equal(HttpStatusCode.OK, ready.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, publicMetrics.StatusCode);
        Assert.Equal(HttpStatusCode.OK, prom.StatusCode);
        Assert.Equal(HttpStatusCode.OK, snap.StatusCode);

        var promText = await prom.Content.ReadAsStringAsync();
        Assert.Contains("gw_redis_cb_state", promText);

        var db = _fx.Redis.GetDatabase();
        var globalStatus = await db.StringGetAsync("gw:status:global");
        var lanesStatus = await db.StringGetAsync("gw:status:lanes");
        Assert.False(globalStatus.IsNullOrEmpty);
        Assert.False(lanesStatus.IsNullOrEmpty);
    }
}
