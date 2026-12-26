using System.Diagnostics;
using System.Net.Http.Headers;
using System.Text.Json;
using MongoDB.Bson;
using MongoDB.Driver;
using StackExchange.Redis;

namespace Gateway.E2E.Tests;

public sealed class GatewayE2EFixture : IAsyncLifetime
{
    public string GatewayBaseUrl { get; } = Environment.GetEnvironmentVariable("E2E_GATEWAY_URL") ?? "http://localhost:5000";
    public string FornecedorBaseUrl { get; } = Environment.GetEnvironmentVariable("E2E_FORNECEDOR_URL") ?? "http://localhost:3001";
    public string KeycloakTokenUrl { get; } = Environment.GetEnvironmentVariable("E2E_KEYCLOAK_TOKEN_URL") ?? "http://localhost:8080/realms/gateway-realm/protocol/openid-connect/token";
    public string MongoConnectionString { get; } = Environment.GetEnvironmentVariable("E2E_MONGODB_URL") ?? "mongodb://localhost:27017";
    public string RedisConnectionString { get; } = Environment.GetEnvironmentVariable("E2E_REDIS_URL") ?? "localhost:6379,abortConnect=false";

    public HttpClient Http { get; } = new() { Timeout = TimeSpan.FromSeconds(10) };
    public IMongoClient MongoClient { get; private set; } = null!;
    public IConnectionMultiplexer Redis { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        MongoClient = new MongoClient(MongoConnectionString);
        Redis = await ConnectionMultiplexer.ConnectAsync(RedisConnectionString);

        // Aguarda gateway /health/ready ficar 200 OK
        var ready = false;
        var deadline = DateTime.UtcNow.AddSeconds(60);
        while (DateTime.UtcNow < deadline)
        {
            try
            {
                var resp = await Http.GetAsync($"{GatewayBaseUrl}/health/ready");
                if (resp.IsSuccessStatusCode)
                {
                    ready = true;
                    break;
                }
            }
            catch
            {
                // Ignora enquanto containers sobem
            }
            await Task.Delay(1000);
        }

        if (!ready)
        {
            throw new TimeoutException($"Gateway did not become ready at {GatewayBaseUrl}/health/ready within 60s.");
        }

        await ResetDefaultMongoConfigAsync();
        await WaitForConfigVersionAsync(1);
    }

    public async Task DisposeAsync()
    {
        try
        {
            await ResetDefaultMongoConfigAsync();
        }
        catch
        {
            // Best-effort cleanup
        }
        Http.Dispose();
        await Redis.DisposeAsync();
    }

    public async Task<string> GetTokenAsync(string clientId, string clientSecret)
    {
        var content = new FormUrlEncodedContent(new Dictionary<string, string>
        {
            ["grant_type"] = "client_credentials",
            ["client_id"] = clientId,
            ["client_secret"] = clientSecret
        });

        var resp = await Http.PostAsync(KeycloakTokenUrl, content);
        resp.EnsureSuccessStatusCode();
        var json = await resp.Content.ReadAsStringAsync();
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.GetProperty("access_token").GetString()!;
    }

    public async Task ResetFornecedorMetricsAndWaitWindowAsync()
    {
        await Http.PostAsync($"{FornecedorBaseUrl}/metrics/reset", null);
        await Redis.GetDatabase().KeyDeleteAsync(["gw:win:global", "gw:demand:priorities",
            "gw:win:lane:payments", "gw:win:lane:orders", "gw:win:lane:customers",
            "gw:win:lane:notifications", "gw:win:lane:default"]);
        await Task.Delay(1100);
    }

    public async Task<JsonDocument> GetFornecedorMetricsAsync()
    {
        var json = await Http.GetStringAsync($"{FornecedorBaseUrl}/metrics");
        return JsonDocument.Parse(json);
    }

    public async Task<HttpResponseMessage> SendGatewayRequestAsync(
        HttpMethod method,
        string path,
        string? bearerToken,
        Dictionary<string, string>? extraHeaders = null)
    {
        using var req = new HttpRequestMessage(method, $"{GatewayBaseUrl}{path}");
        if (!string.IsNullOrEmpty(bearerToken))
        {
            req.Headers.Authorization = new AuthenticationHeaderValue("Bearer", bearerToken);
        }
        if (extraHeaders is not null)
        {
            foreach (var (k, v) in extraHeaders)
            {
                req.Headers.TryAddWithoutValidation(k, v);
            }
        }
        return await Http.SendAsync(req);
    }

    public async Task UpsertMongoConfigAsync(BsonDocument configDoc)
    {
        var coll = MongoClient.GetDatabase("gateway_db").GetCollection<BsonDocument>("gateway_configs");
        await coll.ReplaceOneAsync(
            Builders<BsonDocument>.Filter.Eq("_id", "active_config"),
            configDoc,
            new ReplaceOptions { IsUpsert = true });
    }

    public async Task ResetDefaultMongoConfigAsync(long version = 1)
    {
        var doc = BuildDefaultConfig(version);
        await UpsertMongoConfigAsync(doc);
    }

    public async Task WaitForConfigVersionAsync(long expectedVersion)
    {
        var opsSecret = Environment.GetEnvironmentVariable("OPS_CLIENT_SECRET")
            ?? throw new InvalidOperationException("OPS_CLIENT_SECRET environment variable must be set for E2E tests.");
        var token = await GetTokenAsync("svc-readonly-ops", opsSecret);
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (DateTime.UtcNow < deadline)
        {
            using var resp = await SendGatewayRequestAsync(HttpMethod.Get, "/_internal/status", token);
            if (resp.IsSuccessStatusCode)
            {
                using var doc = JsonDocument.Parse(await resp.Content.ReadAsStringAsync());
                if (doc.RootElement.GetProperty("activeConfigVersion").GetInt64() == expectedVersion)
                    return;
            }
            await Task.Delay(300);
        }
        throw new TimeoutException($"Gateway did not converge to configVersion {expectedVersion}.");
    }

    public static BsonDocument BuildDefaultConfig(long version) => new()
    {
        { "_id", "active_config" },
        { "configVersion", version },
        { "updatedBy", "e2e-test" },
        { "updatedAt", DateTime.UtcNow.ToString("O") },
        { "globalMaxTps", 25 },
        { "safetyMarginTps", 0 },
        { "lanes", new BsonArray
            {
                new BsonDocument
                {
                    { "id", "payments" }, { "baseTps", 8 }, { "priority", 1 }, { "enabled", true }, { "enforcementMode", "enforce" },
                    { "allowedClientIds", new BsonArray { "svc-payments-client" } },
                    { "routes", new BsonArray { new BsonDocument { { "method", "POST" }, { "pathPrefix", "/api/v1/payments" } }, new BsonDocument { { "method", "GET" }, { "pathPrefix", "/api/v1/payments" } } } }
                },
                new BsonDocument
                {
                    { "id", "orders" }, { "baseTps", 6 }, { "priority", 2 }, { "enabled", true }, { "enforcementMode", "enforce" },
                    { "allowedClientIds", new BsonArray { "svc-orders-client", "svc-payments-client" } },
                    { "routes", new BsonArray { new BsonDocument { { "method", "*" }, { "pathPrefix", "/api/v1/orders" } } } }
                },
                new BsonDocument
                {
                    { "id", "customers" }, { "baseTps", 5 }, { "priority", 3 }, { "enabled", true }, { "enforcementMode", "enforce" },
                    { "allowedClientIds", new BsonArray() },
                    { "routes", new BsonArray { new BsonDocument { { "method", "GET" }, { "pathPrefix", "/api/v1/customers" } }, new BsonDocument { { "method", "PUT" }, { "pathPrefix", "/api/v1/customers" } } } }
                },
                new BsonDocument
                {
                    { "id", "notifications" }, { "baseTps", 4 }, { "priority", 4 }, { "enabled", true }, { "enforcementMode", "enforce" },
                    { "allowedClientIds", new BsonArray() },
                    { "routes", new BsonArray { new BsonDocument { { "method", "POST" }, { "pathPrefix", "/api/v1/notifications" } } } }
                },
                new BsonDocument
                {
                    { "id", "default" }, { "baseTps", 2 }, { "priority", 999 }, { "enabled", true }, { "enforcementMode", "enforce" },
                    { "allowedClientIds", new BsonArray() },
                    { "routes", new BsonArray() }
                }
            }
        }
    };

    public static async Task<int> RunDockerComposeCommandAsync(string args)
    {
        var psi = new ProcessStartInfo("docker", $"compose {args}")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false
        };
        using var proc = Process.Start(psi)!;
        // Drena stdout/stderr em paralelo antes de WaitForExitAsync para evitar deadlock de pipe
        var stdoutTask = proc.StandardOutput.ReadToEndAsync();
        var stderrTask = proc.StandardError.ReadToEndAsync();
        await Task.WhenAll(stdoutTask, stderrTask, proc.WaitForExitAsync());
        return proc.ExitCode;
    }
}
