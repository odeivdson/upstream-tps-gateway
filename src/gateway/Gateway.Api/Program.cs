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
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

// Limites Kestrel defensivos contra payloads gigantes e conexoes slow-drip
var maxBodyBytes = long.TryParse(builder.Configuration["MAX_REQUEST_BODY_BYTES"], out var mb)
    ? Math.Max(64 * 1024, mb)
    : 2 * 1024 * 1024;
builder.WebHost.ConfigureKestrel(kestrel =>
{
    kestrel.Limits.MaxRequestBodySize = maxBodyBytes;
    kestrel.Limits.RequestHeadersTimeout = TimeSpan.FromSeconds(10);
    kestrel.Limits.KeepAliveTimeout = TimeSpan.FromSeconds(65);
});

// ShutdownTimeout para drenagem de requisicoes em voo no encerramento
builder.Services.Configure<HostOptions>(opts =>
{
    opts.ShutdownTimeout = TimeSpan.FromSeconds(15);
});

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddHttpForwarder();

// OpenTelemetry Metrics + Prometheus (/metrics) com buckets sub-5ms para p50/p95/p99 precisos
double[] latencyBucketsMs = [0.1, 0.25, 0.5, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000];
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics =>
    {
        metrics.AddMeter(GatewayTelemetry.MeterName);
        metrics.AddView("gw.request.duration.ms", new ExplicitBucketHistogramConfiguration { Boundaries = latencyBucketsMs });
        metrics.AddView("gw.upstream.duration.ms", new ExplicitBucketHistogramConfiguration { Boundaries = latencyBucketsMs });
        metrics.AddPrometheusExporter();
    });

// MongoDB Config Sync Worker (ISnapshotProvider)
var mongoConn = builder.Configuration["MONGODB_CONNECTION"] ?? "mongodb://localhost:27017";
var mongoDb = builder.Configuration["MONGODB_DATABASE"] ?? "gateway_db";
var mongoColl = builder.Configuration["MONGODB_CONFIG_COLLECTION"] ?? "gateway_configs";
var safetyMargin = int.TryParse(builder.Configuration["SAFETY_MARGIN_TPS"], out var sm) ? Math.Max(0, sm) : 0;

builder.Services.AddSingleton<IMongoClient>(_ => new MongoClient(mongoConn));
builder.Services.AddSingleton(new MongoConfigOptions(mongoConn, mongoDb, mongoColl, PollIntervalMs: 1500, DefaultSafetyMarginTps: safetyMargin));
builder.Services.AddSingleton<MongoConfigSyncWorker>();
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

var requireHttpsMetadata = !builder.Environment.IsDevelopment() &&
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
});
builder.Services.AddSingleton<InboundJwtAuthValidator>(sp => new InboundJwtAuthValidator(
    sp.GetRequiredService<IHttpClientFactory>().CreateClient("KeycloakJwks"),
    sp.GetRequiredService<KeycloakAuthOptions>(),
    sp.GetRequiredService<ILogger<InboundJwtAuthValidator>>()));
builder.Services.AddSingleton<ITokenValidator>(sp => sp.GetRequiredService<InboundJwtAuthValidator>());
builder.Services.AddHostedService(sp => sp.GetRequiredService<InboundJwtAuthValidator>());

// Redis, Circuit Breaker Lock-Free, AIMD, Status Publisher & Telemetry
var redisConn = builder.Configuration["REDIS_CONNECTION"] ?? "localhost:6379,abortConnect=false,syncTimeout=25,asyncTimeout=25";
var instanceId = builder.Configuration["GATEWAY_INSTANCE_ID"] ?? $"gw-{Environment.MachineName}-{Environment.ProcessId}";
var fallbackReplicas = int.TryParse(builder.Configuration["GATEWAY_REPLICA_COUNT"], out var rc) ? Math.Max(1, rc) : 1;
var headroomTps = int.TryParse(builder.Configuration["PRIORITY_HEADROOM_TPS"], out var ht) ? Math.Max(0, ht) : 0;
var maxQueueWaitMs = int.TryParse(builder.Configuration["MAX_QUEUE_WAIT_MS"], out var mqw) ? Math.Clamp(mqw, 0, 2000) : 0;
var maxQueueSize = int.TryParse(builder.Configuration["MAX_QUEUE_SIZE"], out var mqs) ? Math.Clamp(mqs, 1, 1024) : 64;

builder.Services.AddSingleton(_ => new PriorityWaitQueue(maxQueueWaitMs, maxQueueSize));

builder.Services.AddSingleton<IConnectionMultiplexer>(_ =>
{
    var configOptions = ConfigurationOptions.Parse(redisConn);
    configOptions.AbortOnConnectFail = false;
    return ConnectionMultiplexer.Connect(configOptions);
});
builder.Services.AddSingleton<LockFreeCircuitBreaker>(_ => new LockFreeCircuitBreaker(failureThreshold: 3, openDurationMs: 5000, cooldownMs: 1000, probeLeaseMs: 5000));
builder.Services.AddSingleton<IAimdController>(_ => new AimdCeilingController(recoverySuccessThreshold: 50, maxReductionTps: 10, decreaseCooldownMs: 1000));
builder.Services.AddSingleton<IGatewayTelemetry, GatewayTelemetry>();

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

builder.Services.AddSingleton(sp => new RedisLuaRateLimiter(sp.GetRequiredService<IConnectionMultiplexer>(), headroomTps));
builder.Services.AddSingleton<IRateLimiter, ResilientRateLimiter>();

// Auth Outbound (NoOp no simulador)
builder.Services.AddSingleton<IUpstreamAuthProvider, NoOpUpstreamAuthProvider>();

// Proxy options e Transformer singleton (zero alocacao por request)
var upstreamBaseUrl = builder.Configuration["UPSTREAM_BASE_URL"] ?? "http://localhost:3001";
var allowSimulateHeaders = string.Equals(builder.Configuration["ALLOW_SIMULATE_HEADERS"], "true", StringComparison.OrdinalIgnoreCase);
builder.Services.AddSingleton(new GatewayProxyOptions(upstreamBaseUrl, allowSimulateHeaders, TotalTimeoutSeconds: 30));
builder.Services.AddSingleton(sp => new GatewayHttpTransformer(
    sp.GetRequiredService<IUpstreamAuthProvider>(),
    sp.GetRequiredService<IAimdController>(),
    sp.GetRequiredService<IGatewayTelemetry>(),
    allowSimulateHeaders));

// Bulkhead e SocketsHttpHandler enxuto para proxy bruto
builder.Services.AddSingleton(_ => new HttpMessageInvoker(new SocketsHttpHandler
{
    UseProxy = false,
    AllowAutoRedirect = false,
    AutomaticDecompression = DecompressionMethods.None,
    UseCookies = false,
    MaxConnectionsPerServer = 200,
    ConnectTimeout = TimeSpan.FromSeconds(3),
    PooledConnectionLifetime = TimeSpan.FromMinutes(2)
}));

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

// Endpoint Prometheus /metrics fora do catch-all e do limitador de TPS
app.MapPrometheusScrapingEndpoint("/metrics");

app.MapControllers();

app.Run();
