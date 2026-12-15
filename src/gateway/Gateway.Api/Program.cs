using System.Net;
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

// ShutdownTimeout para drenagem de requisicoes em voo no encerramento
builder.Services.Configure<HostOptions>(opts =>
{
    opts.ShutdownTimeout = TimeSpan.FromSeconds(15);
});

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddHttpForwarder();

// OpenTelemetry Metrics + Prometheus (/metrics)
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics =>
    {
        metrics.AddMeter(GatewayTelemetry.MeterName);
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
builder.Services.AddHostedService(sp => sp.GetRequiredService<MongoConfigSyncWorker>());

// Keycloak JWKS Auth Validator (ITokenValidator)
var issuer = builder.Configuration["KEYCLOAK_ISSUER"] ?? "http://localhost:8080/realms/gateway-realm";
var validIssuersRaw = builder.Configuration["KEYCLOAK_VALID_ISSUERS"];
var validIssuers = string.IsNullOrWhiteSpace(validIssuersRaw)
    ? new[] { issuer }
    : validIssuersRaw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
var audience = builder.Configuration["KEYCLOAK_AUDIENCE"] ?? "upstream-tps-gateway";
var jwksUrl = builder.Configuration["KEYCLOAK_JWKS_URL"] ?? $"{issuer}/protocol/openid-connect/certs";

builder.Services.AddSingleton(new KeycloakAuthOptions(issuer, audience, jwksUrl, ValidIssuers: validIssuers));
builder.Services.AddHttpClient("KeycloakJwks", client =>
{
    client.Timeout = TimeSpan.FromSeconds(5);
});
builder.Services.AddSingleton<InboundJwtAuthValidator>(sp => new InboundJwtAuthValidator(
    sp.GetRequiredService<IHttpClientFactory>().CreateClient("KeycloakJwks"),
    sp.GetRequiredService<KeycloakAuthOptions>(),
    sp.GetRequiredService<ILogger<InboundJwtAuthValidator>>()));
builder.Services.AddSingleton<ITokenValidator>(sp => sp.GetRequiredService<InboundJwtAuthValidator>());
builder.Services.AddHostedService(sp => sp.GetRequiredService<InboundJwtAuthValidator>());

// Redis, Circuit Breaker Lock-Free, AIMD, Status Publisher & Telemetry
var redisConn = builder.Configuration["REDIS_CONNECTION"] ?? "localhost:6379,abortConnect=false,syncTimeout=25,asyncTimeout=25";
var instanceId = builder.Configuration["GATEWAY_INSTANCE_ID"] ?? $"gw-{Environment.MachineName}";
var fallbackReplicas = int.TryParse(builder.Configuration["GATEWAY_REPLICA_COUNT"], out var rc) ? Math.Max(1, rc) : 1;

builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(redisConn));
builder.Services.AddSingleton<LockFreeCircuitBreaker>(_ => new LockFreeCircuitBreaker(failureThreshold: 3, openDurationMs: 5000, cooldownMs: 1000));
builder.Services.AddSingleton<IAimdController, AimdCeilingController>();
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

builder.Services.AddSingleton<RedisLuaRateLimiter>();
builder.Services.AddSingleton<IRateLimiter, ResilientRateLimiter>();

// Auth Outbound (NoOp no simulador)
builder.Services.AddSingleton<IUpstreamAuthProvider, NoOpUpstreamAuthProvider>();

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

app.UseSwagger();
app.UseSwaggerUI();

// Endpoint Prometheus /metrics fora do catch-all e do limitador de TPS
app.MapPrometheusScrapingEndpoint("/metrics");

app.MapControllers();

app.Run();
