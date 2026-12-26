using System.Net;
using Gateway.Api.Controllers;
using Gateway.Application.Ports;
using Gateway.Infrastructure.Auth;
using Gateway.Infrastructure.Config;
using Gateway.Infrastructure.RateLimiting;
using Gateway.Infrastructure.Resilience;
using Gateway.Infrastructure.Telemetry;
using MongoDB.Driver;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using StackExchange.Redis;

// Modo healthcheck integrado (permite imagem runtime chiseled/sem curl)
if (args is ["--healthcheck", var healthUrl])
{
    try
    {
        using var hcClient = new HttpClient { Timeout = TimeSpan.FromSeconds(2) };
        using var hcResp = await hcClient.GetAsync(healthUrl);
        return hcResp.IsSuccessStatusCode ? 0 : 1;
    }
    catch
    {
        return 1;
    }
}

var builder = WebApplication.CreateBuilder(args);

var publicPort = int.TryParse(builder.Configuration["GATEWAY_PORT"], out var pp) ? pp : 8080;
var managementPort = int.TryParse(builder.Configuration["MANAGEMENT_PORT"], out var mp) ? Math.Max(0, mp) : 0;
var isDevelopment = builder.Environment.IsDevelopment();

var maxBodyBytes = long.TryParse(builder.Configuration["MAX_REQUEST_BODY_BYTES"], out var mb)
    ? Math.Max(64 * 1024, mb)
    : 2 * 1024 * 1024;
builder.WebHost.ConfigureKestrel(kestrel =>
{
    kestrel.Limits.MaxRequestBodySize = maxBodyBytes;
    kestrel.Limits.RequestHeadersTimeout = TimeSpan.FromSeconds(10);
    kestrel.Limits.KeepAliveTimeout = TimeSpan.FromSeconds(65);

    if (managementPort > 0)
    {
        kestrel.ListenAnyIP(publicPort);
        kestrel.ListenAnyIP(managementPort);
    }
});

builder.Services.Configure<HostOptions>(opts =>
{
    opts.ShutdownTimeout = TimeSpan.FromSeconds(15);
});

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddHttpForwarder();

// OpenTelemetry Metrics (Prometheus /metrics) + Distributed Tracing (W3C / OTLP)
double[] latencyBucketsMs = [0.1, 0.25, 0.5, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000];
var otlpEndpoint = builder.Configuration["OTEL_EXPORTER_OTLP_ENDPOINT"];
builder.Services.AddOpenTelemetry()
    .ConfigureResource(res => res.AddService(
        serviceName: builder.Configuration["OTEL_SERVICE_NAME"] ?? "upstream-tps-gateway",
        serviceVersion: "1.0.0"))
    .WithMetrics(metrics =>
    {
        metrics.AddMeter(GatewayTelemetry.MeterName);
        metrics.AddView("gw.request.duration.ms", new ExplicitBucketHistogramConfiguration { Boundaries = latencyBucketsMs });
        metrics.AddView("gw.upstream.duration.ms", new ExplicitBucketHistogramConfiguration { Boundaries = latencyBucketsMs });
        metrics.AddView("gw.redis.eval.duration.ms", new ExplicitBucketHistogramConfiguration { Boundaries = latencyBucketsMs });
        metrics.AddView("gw.queue.wait.ms", new ExplicitBucketHistogramConfiguration { Boundaries = latencyBucketsMs });
        metrics.AddPrometheusExporter();
    })
    .WithTracing(tracing =>
    {
        tracing.AddSource(GatewayTelemetry.ActivitySourceName);
        tracing.AddAspNetCoreInstrumentation(opts =>
        {
            opts.Filter = ctx => !ctx.Request.Path.StartsWithSegments("/health") &&
                                 !ctx.Request.Path.StartsWithSegments("/metrics");
        });
        tracing.AddHttpClientInstrumentation();
        if (!string.IsNullOrWhiteSpace(otlpEndpoint) && Uri.TryCreate(otlpEndpoint, UriKind.Absolute, out var otlpUri))
        {
            tracing.AddOtlpExporter(o => o.Endpoint = otlpUri);
        }
    });

var instanceId = builder.Configuration["GATEWAY_INSTANCE_ID"] ?? $"gw-{Environment.MachineName}-{Environment.ProcessId}";

// Redis connection
var redisConn = builder.Configuration["REDIS_CONNECTION"] ?? "localhost:6379,abortConnect=false,syncTimeout=25,asyncTimeout=25";
builder.Services.AddSingleton<IConnectionMultiplexer>(_ =>
{
    var configOptions = ConfigurationOptions.Parse(redisConn);
    configOptions.AbortOnConnectFail = false;
    return ConnectionMultiplexer.Connect(configOptions);
});

// Politica de seguranca para URLs multi-upstream (SSRF / TLS)
var requireHttpsUpstreams = !isDevelopment &&
    !string.Equals(builder.Configuration["UPSTREAM_REQUIRE_HTTPS"], "false", StringComparison.OrdinalIgnoreCase);
var allowedHostsRaw = builder.Configuration["UPSTREAM_ALLOWED_HOSTS"];
IReadOnlySet<string>? allowedUpstreamHosts = string.IsNullOrWhiteSpace(allowedHostsRaw)
    ? null
    : new HashSet<string>(
        allowedHostsRaw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries),
        StringComparer.OrdinalIgnoreCase);
var blockInternalUpstreamIps = !isDevelopment &&
    !string.Equals(builder.Configuration["UPSTREAM_BLOCK_INTERNAL_IPS"], "false", StringComparison.OrdinalIgnoreCase);

// MongoDB Config Sync Worker (ISnapshotProvider) + Redis Pub/Sub invalidation listener
var mongoConn = builder.Configuration["MONGODB_CONNECTION"] ?? "mongodb://localhost:27017";
var mongoDb = builder.Configuration["MONGODB_DATABASE"] ?? "gateway_db";
var mongoColl = builder.Configuration["MONGODB_CONFIG_COLLECTION"] ?? "gateway_configs";
var safetyMargin = int.TryParse(builder.Configuration["SAFETY_MARGIN_TPS"], out var sm) ? Math.Max(0, sm) : 0;

builder.Services.AddSingleton<IMongoClient>(_ => new MongoClient(mongoConn));
builder.Services.AddSingleton(new MongoConfigOptions(
    mongoConn,
    mongoDb,
    mongoColl,
    PollIntervalMs: 1500,
    DefaultSafetyMarginTps: safetyMargin,
    RequireHttpsUpstreams: requireHttpsUpstreams,
    AllowedUpstreamHosts: allowedUpstreamHosts));
builder.Services.AddSingleton<MongoConfigSyncWorker>(sp => new MongoConfigSyncWorker(
    sp.GetRequiredService<IMongoClient>(),
    sp.GetRequiredService<MongoConfigOptions>(),
    sp.GetRequiredService<IGatewayTelemetry>(),
    sp.GetRequiredService<ILogger<MongoConfigSyncWorker>>(),
    sp.GetRequiredService<IConnectionMultiplexer>()));
builder.Services.AddSingleton<ISnapshotProvider>(sp => sp.GetRequiredService<MongoConfigSyncWorker>());
builder.Services.AddSingleton<IConfigMutationStore, MongoConfigMutationStore>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<MongoConfigSyncWorker>());

// Keycloak JWKS Auth Validator (ITokenValidator)
var issuer = builder.Configuration["KEYCLOAK_ISSUER"] ?? "http://localhost:8080/realms/gateway-realm";
var validIssuersRaw = builder.Configuration["KEYCLOAK_VALID_ISSUERS"];
var validIssuers = string.IsNullOrWhiteSpace(validIssuersRaw)
    ? new[] { issuer }
    : validIssuersRaw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
var audience = builder.Configuration["KEYCLOAK_AUDIENCE"] ?? "upstream-tps-gateway";
var jwksUrl = builder.Configuration["KEYCLOAK_JWKS_URL"] ?? $"{issuer}/protocol/openid-connect/certs";

var requireHttpsMetadata = !isDevelopment &&
    !string.Equals(builder.Configuration["KEYCLOAK_REQUIRE_HTTPS"], "false", StringComparison.OrdinalIgnoreCase);
if (requireHttpsMetadata && !jwksUrl.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
{
    throw new InvalidOperationException("KEYCLOAK_JWKS_URL must use HTTPS outside Development (or set KEYCLOAK_REQUIRE_HTTPS=false explicitly).");
}

builder.Services.AddSingleton(new KeycloakAuthOptions(issuer, audience, jwksUrl, ValidIssuers: validIssuers));
builder.Services.AddHttpClient("KeycloakJwks", client =>
{
    client.Timeout = TimeSpan.FromSeconds(5);
    client.MaxResponseContentBufferSize = 256 * 1024;
})
.ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler
{
    AllowAutoRedirect = false,
    UseProxy = false,
    PooledConnectionLifetime = TimeSpan.FromMinutes(2),
    ConnectTimeout = TimeSpan.FromSeconds(3)
});
builder.Services.AddSingleton<InboundJwtAuthValidator>(sp => new InboundJwtAuthValidator(
    sp.GetRequiredService<IHttpClientFactory>().CreateClient("KeycloakJwks"),
    sp.GetRequiredService<KeycloakAuthOptions>(),
    sp.GetRequiredService<ILogger<InboundJwtAuthValidator>>()));
builder.Services.AddSingleton<ITokenValidator>(sp => sp.GetRequiredService<InboundJwtAuthValidator>());
builder.Services.AddHostedService(sp => sp.GetRequiredService<InboundJwtAuthValidator>());

// Resilience: Circuit Breakers (Redis + per-upstream 5xx), Cluster AIMD, Queue & Telemetry
var fallbackReplicas = int.TryParse(builder.Configuration["GATEWAY_REPLICA_COUNT"], out var rc) ? Math.Max(1, rc) : 1;
var headroomTps = int.TryParse(builder.Configuration["PRIORITY_HEADROOM_TPS"], out var ht) ? Math.Max(0, ht) : 0;
var maxQueueWaitMs = int.TryParse(builder.Configuration["MAX_QUEUE_WAIT_MS"], out var mqw) ? Math.Clamp(mqw, 0, 2000) : 0;
var maxQueueSize = int.TryParse(builder.Configuration["MAX_QUEUE_SIZE"], out var mqs) ? Math.Clamp(mqs, 1, 1024) : 64;
var clusterAimdEnabled = !string.Equals(builder.Configuration["AIMD_CLUSTER_SYNC"], "false", StringComparison.OrdinalIgnoreCase);

builder.Services.AddSingleton<LockFreeCircuitBreaker>(sp => new LockFreeCircuitBreaker(
    failureThreshold: 3,
    openDurationMs: 5000,
    cooldownMs: 1000,
    probeLeaseMs: 5000,
    logger: sp.GetRequiredService<ILogger<LockFreeCircuitBreaker>>(),
    name: "redis"));

builder.Services.AddSingleton<AimdCeilingController>(sp => new AimdCeilingController(
    recoverySuccessThreshold: 50,
    maxReductionTps: 10,
    decreaseCooldownMs: 1000,
    logger: sp.GetRequiredService<ILogger<AimdCeilingController>>()));

builder.Services.AddSingleton<IAimdController>(sp =>
{
    var local = sp.GetRequiredService<AimdCeilingController>();
    if (!clusterAimdEnabled)
        return local;

    return new RedisClusterAimdController(
        sp.GetRequiredService<IConnectionMultiplexer>(),
        local,
        sp.GetRequiredService<ILogger<RedisClusterAimdController>>(),
        maxReductionTps: 10,
        decreaseCooldownMs: 1000);
});

builder.Services.AddSingleton<GatewayTelemetry>(sp => new GatewayTelemetry(
    sp.GetRequiredService<LockFreeCircuitBreaker>(),
    sp.GetRequiredService<IAimdController>()));
builder.Services.AddSingleton<IGatewayTelemetry>(sp => sp.GetRequiredService<GatewayTelemetry>());

builder.Services.AddSingleton(sp =>
{
    var queue = new PriorityWaitQueue(
        maxQueueWaitMs,
        maxQueueSize,
        telemetry: sp.GetRequiredService<IGatewayTelemetry>());
    sp.GetRequiredService<GatewayTelemetry>().AttachPriorityQueue(queue);
    return queue;
});

builder.Services.AddSingleton(sp => new UpstreamCircuitBreakerRegistry(
    failureThreshold: int.TryParse(builder.Configuration["UPSTREAM_CB_FAILURE_THRESHOLD"], out var uft) ? Math.Max(1, uft) : 5,
    openDurationMs: int.TryParse(builder.Configuration["UPSTREAM_CB_OPEN_MS"], out var uom) ? Math.Max(500, uom) : 10_000,
    cooldownMs: 1000,
    probeLeaseMs: 5000,
    telemetry: sp.GetRequiredService<IGatewayTelemetry>(),
    logger: sp.GetRequiredService<ILogger<UpstreamCircuitBreakerRegistry>>()));

builder.Services.AddSingleton<RedisStatusPublisher>(sp => new RedisStatusPublisher(
    sp.GetRequiredService<IConnectionMultiplexer>(),
    sp.GetRequiredService<ISnapshotProvider>(),
    sp.GetRequiredService<LockFreeCircuitBreaker>(),
    sp.GetRequiredService<IAimdController>(),
    sp.GetRequiredService<ILogger<RedisStatusPublisher>>(),
    instanceId,
    fallbackReplicas));
builder.Services.AddSingleton<IReplicaDiscovery>(sp => sp.GetRequiredService<RedisStatusPublisher>());
builder.Services.AddHostedService(sp => sp.GetRequiredService<RedisStatusPublisher>());

builder.Services.AddSingleton(sp => new RedisLuaRateLimiter(
    sp.GetRequiredService<IConnectionMultiplexer>(),
    headroomTps,
    sp.GetRequiredService<IGatewayTelemetry>(),
    instanceId));
builder.Services.AddSingleton<IRateLimiter, ResilientRateLimiter>();

// Outbound Auth (fail-fast para modo desconhecido + HTTPS/no-redirect/cap em OAuth2)
builder.Services.AddHttpClient("UpstreamOAuth2", client =>
{
    client.Timeout = TimeSpan.FromSeconds(5);
    client.MaxResponseContentBufferSize = 64 * 1024;
})
.ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler
{
    AllowAutoRedirect = false,
    UseProxy = false,
    PooledConnectionLifetime = TimeSpan.FromMinutes(2),
    ConnectTimeout = TimeSpan.FromSeconds(3)
});
builder.Services.AddSingleton<IUpstreamAuthProvider>(sp =>
{
    var mode = (builder.Configuration["UPSTREAM_AUTH_MODE"] ?? "noop").Trim().ToLowerInvariant();
    IUpstreamAuthProvider defaultProvider = mode switch
    {
        "noop" => new NoOpUpstreamAuthProvider(),
        "apikey" => new ApiKeyUpstreamAuthProvider(
            builder.Configuration["UPSTREAM_API_KEY_HEADER"] ?? "X-Api-Key",
            builder.Configuration["UPSTREAM_API_KEY"]
                ?? throw new InvalidOperationException("UPSTREAM_API_KEY is required when UPSTREAM_AUTH_MODE=apikey.")),
        "oauth2" => BuildOAuth2Provider(sp, builder.Configuration, isDevelopment),
        _ => throw new InvalidOperationException($"Unsupported UPSTREAM_AUTH_MODE: '{mode}'. Allowed: noop, apikey, oauth2.")
    };
    return new UpstreamAuthProviderRouter(defaultProvider);
});

var upstreamBaseUrl = builder.Configuration["UPSTREAM_BASE_URL"] ?? "http://localhost:3001";
var allowSimulateHeaders = string.Equals(builder.Configuration["ALLOW_SIMULATE_HEADERS"], "true", StringComparison.OrdinalIgnoreCase);
builder.Services.AddSingleton(new GatewayProxyOptions(upstreamBaseUrl, allowSimulateHeaders, TotalTimeoutSeconds: 30));
builder.Services.AddSingleton(sp => new GatewayHttpTransformer(
    sp.GetRequiredService<IUpstreamAuthProvider>(),
    sp.GetRequiredService<IAimdController>(),
    sp.GetRequiredService<IGatewayTelemetry>(),
    allowSimulateHeaders));

// Bulkhead de sockets separado por prioridade (P1 vs normal) e por upstream + mTLS escopado por profile
var mtlsCert = MtlsCertificateLoader.LoadFromPath(
    builder.Configuration["UPSTREAM_MTLS_CERT_PATH"],
    builder.Configuration["UPSTREAM_MTLS_CERT_PASSWORD"]);
var mtlsAuthProfile = builder.Configuration["UPSTREAM_MTLS_AUTH_PROFILE"] ?? "mtls";
var highConn = int.TryParse(builder.Configuration["UPSTREAM_MAX_CONN_HIGH_PRIORITY"], out var hcm) ? Math.Max(4, hcm) : 50;
var normConn = int.TryParse(builder.Configuration["UPSTREAM_MAX_CONN_NORMAL_PRIORITY"], out var ncm) ? Math.Max(4, ncm) : 150;
builder.Services.AddSingleton(_ => new PriorityBulkheadInvoker(
    highConn,
    normConn,
    clientCertificate: mtlsCert,
    mtlsAuthProfile: mtlsAuthProfile,
    blockInternalIps: blockInternalUpstreamIps));

builder.Services.AddSingleton(_ => new HttpMessageInvoker(new SocketsHttpHandler
{
    UseProxy = false,
    AllowAutoRedirect = false,
    AutomaticDecompression = DecompressionMethods.None,
    UseCookies = false,
    MaxConnectionsPerServer = highConn + normConn,
    ConnectTimeout = TimeSpan.FromSeconds(3),
    PooledConnectionLifetime = TimeSpan.FromMinutes(2)
}));

var app = builder.Build();

// Isolamento bidirecional quando MANAGEMENT_PORT > 0:
// - Porta publica (8080): bloqueia /metrics e /_internal/*
// - Porta de management (9090): permite apenas /metrics, /_internal/* e /health/*
if (managementPort > 0)
{
    app.Use(async (ctx, next) =>
    {
        var isMgmtEndpoint = ctx.Request.Path.StartsWithSegments("/metrics", StringComparison.OrdinalIgnoreCase) ||
                             ctx.Request.Path.StartsWithSegments("/_internal", StringComparison.OrdinalIgnoreCase);
        var isHealth = ctx.Request.Path.StartsWithSegments("/health", StringComparison.OrdinalIgnoreCase);
        var onMgmtPort = ctx.Connection.LocalPort == managementPort;

        if (!onMgmtPort && isMgmtEndpoint)
        {
            ctx.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        if (onMgmtPort && !isMgmtEndpoint && !isHealth)
        {
            ctx.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        await next();
    });
}

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.MapPrometheusScrapingEndpoint("/metrics");
app.MapControllers();

app.Run();
return 0;

static OAuth2ClientCredentialsAuthProvider BuildOAuth2Provider(
    IServiceProvider sp,
    IConfiguration configuration,
    bool isDev)
{
    var tokenUrl = configuration["UPSTREAM_OAUTH2_TOKEN_URL"]
        ?? throw new InvalidOperationException("UPSTREAM_OAUTH2_TOKEN_URL is required when UPSTREAM_AUTH_MODE=oauth2.");
    if (!isDev && !tokenUrl.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
    {
        throw new InvalidOperationException("UPSTREAM_OAUTH2_TOKEN_URL must use HTTPS outside Development.");
    }

    return new OAuth2ClientCredentialsAuthProvider(
        sp.GetRequiredService<IHttpClientFactory>().CreateClient("UpstreamOAuth2"),
        new OAuth2UpstreamAuthOptions(
            tokenUrl,
            configuration["UPSTREAM_OAUTH2_CLIENT_ID"]
                ?? throw new InvalidOperationException("UPSTREAM_OAUTH2_CLIENT_ID is required when UPSTREAM_AUTH_MODE=oauth2."),
            configuration["UPSTREAM_OAUTH2_CLIENT_SECRET"]
                ?? throw new InvalidOperationException("UPSTREAM_OAUTH2_CLIENT_SECRET is required when UPSTREAM_AUTH_MODE=oauth2."),
            configuration["UPSTREAM_OAUTH2_SCOPE"]));
}

public partial class Program { }
