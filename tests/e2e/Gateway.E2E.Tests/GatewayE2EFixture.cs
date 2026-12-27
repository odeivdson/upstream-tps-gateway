using System.Diagnostics;
using System.Net.Http.Headers;
using System.Text.Json;
using MongoDB.Bson;
using MongoDB.Driver;
using StackExchange.Redis;

namespace Gateway.E2E.Tests;

public sealed class GatewayE2EFixture : IAsyncLifetime
{
    public string GatewayBaseUrl { get; }
    public string ManagementBaseUrl { get; }
    public string FornecedorBaseUrl { get; }
    public string KeycloakTokenUrl { get; }
    public string MongoConnectionString { get; }
    public string RedisConnectionString { get; }

    public HttpClient Http { get; } = new() { Timeout = TimeSpan.FromSeconds(10) };
    public IMongoClient MongoClient { get; private set; } = null!;
    public IConnectionMultiplexer Redis { get; private set; } = null!;

    public GatewayE2EFixture()
    {
        LoadDotEnvIfPresent();

        GatewayBaseUrl = Environment.GetEnvironmentVariable("E2E_GATEWAY_URL") ?? "http://localhost:5000";
        ManagementBaseUrl = Environment.GetEnvironmentVariable("E2E_MANAGEMENT_URL") ?? "http://localhost:9090";
        FornecedorBaseUrl = Environment.GetEnvironmentVariable("E2E_FORNECEDOR_URL") ?? "http://localhost:3001";
        KeycloakTokenUrl = Environment.GetEnvironmentVariable("E2E_KEYCLOAK_TOKEN_URL") ?? "http://localhost:8080/realms/gateway-realm/protocol/openid-connect/token";
        MongoConnectionString = ResolveMongoConnectionString();
        RedisConnectionString = ResolveRedisConnectionString();
    }

    private static string ResolveMongoConnectionString()
    {
        var explicitUrl = Environment.GetEnvironmentVariable("E2E_MONGODB_URL");
        if (!string.IsNullOrWhiteSpace(explicitUrl))
            return explicitUrl;

        var appPass = Environment.GetEnvironmentVariable("MONGO_APP_PASSWORD");
        if (!string.IsNullOrWhiteSpace(appPass))
        {
            var appUser = Environment.GetEnvironmentVariable("MONGO_APP_USER") ?? "gateway_app";
            return $"mongodb://{Uri.EscapeDataString(appUser)}:{Uri.EscapeDataString(appPass)}@localhost:27017/gateway_db?authSource=gateway_db";
        }

        var rootUser = Environment.GetEnvironmentVariable("MONGO_ROOT_USER");
        var rootPass = Environment.GetEnvironmentVariable("MONGO_ROOT_PASSWORD");
        if (!string.IsNullOrWhiteSpace(rootUser) && !string.IsNullOrWhiteSpace(rootPass))
        {
            return $"mongodb://{Uri.EscapeDataString(rootUser)}:{Uri.EscapeDataString(rootPass)}@localhost:27017/gateway_db?authSource=admin";
        }

        return "mongodb://localhost:27017";
    }

    private static string ResolveRedisConnectionString()
    {
        var explicitUrl = Environment.GetEnvironmentVariable("E2E_REDIS_URL");
        if (!string.IsNullOrWhiteSpace(explicitUrl))
            return explicitUrl;

        var redisPass = Environment.GetEnvironmentVariable("REDIS_PASSWORD");
        return string.IsNullOrWhiteSpace(redisPass)
            ? "localhost:6379,abortConnect=false"
            : $"localhost:6379,password={redisPass},abortConnect=false";
    }

    private static void LoadDotEnvIfPresent()
    {
        foreach (var startDir in new[] { Directory.GetCurrentDirectory(), AppContext.BaseDirectory })
        {
            var dir = new DirectoryInfo(startDir);
            while (dir is not null)
            {
                var candidate = Path.Combine(dir.FullName, ".env");
                if (File.Exists(candidate))
                {
                    foreach (var rawLine in File.ReadAllLines(candidate))
                    {
                        var line = rawLine.Trim();
                        if (line.Length == 0 || line.StartsWith('#'))
                            continue;

                        var eq = line.IndexOf('=');
                        if (eq <= 0)
                            continue;

                        var key = line[..eq].Trim();
                        var value = line[(eq + 1)..].Trim().Trim('"');
                        if (!string.IsNullOrEmpty(key) && Environment.GetEnvironmentVariable(key) is null)
                        {
                            Environment.SetEnvironmentVariable(key, value);
                        }
                    }
                    return;
                }
                dir = dir.Parent;
            }
        }
    }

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

        var initVersion = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        await ResetDefaultMongoConfigAsync(initVersion);
        await WaitForConfigVersionAsync(initVersion);
    }

    public async Task DisposeAsync()
    {
        try
        {
            await ResetDefaultMongoConfigAsync(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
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
        using var resetResp = await Http.PostAsync($"{FornecedorBaseUrl}/metrics/reset", null);
        await Redis.GetDatabase().KeyDeleteAsync([
            "gw:{default}:win:global", "gw:{default}:demand:priorities",
            "gw:{default}:win:lane:payments", "gw:{default}:win:lane:orders", "gw:{default}:win:lane:customers",
            "gw:{default}:win:lane:notifications", "gw:{default}:win:lane:default",
            "gw:{default}:aimd:reduction", "gw:{default}:aimd:cooldown", "gw:{default}:aimd:recovery_cooldown"
        ]);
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
        var baseUrl = path.StartsWith("/_internal", StringComparison.OrdinalIgnoreCase)
            ? ManagementBaseUrl
            : GatewayBaseUrl;
        using var req = new HttpRequestMessage(method, $"{baseUrl}{path}");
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
