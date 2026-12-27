using Gateway.Domain.Models;
using Gateway.Domain.Validation;
using Gateway.Infrastructure.Config;
using Gateway.Infrastructure.RateLimiting;
using Gateway.Infrastructure.Resilience;
using Gateway.Infrastructure.Telemetry;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Bson;
using MongoDB.Driver;
using StackExchange.Redis;
using Testcontainers.MongoDb;
using Testcontainers.Redis;

namespace Gateway.IntegrationTests;

public sealed class RedisAndMongoIntegrationTests : IAsyncLifetime
{
    private readonly RedisContainer _redisContainer = new RedisBuilder("redis:7-alpine")
        .Build();

    private readonly MongoDbContainer _mongoContainer = new MongoDbBuilder("mongo:7")
        .Build();

    private IConnectionMultiplexer _redis = null!;
    private IMongoClient _mongo = null!;

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_redisContainer.StartAsync(), _mongoContainer.StartAsync());
        _redis = await ConnectionMultiplexer.ConnectAsync($"{_redisContainer.GetConnectionString()},abortConnect=false,syncTimeout=2000,asyncTimeout=2000");
        _mongo = new MongoClient(_mongoContainer.GetConnectionString());
    }

    public async Task DisposeAsync()
    {
        await _redis.DisposeAsync();
        await Task.WhenAll(_redisContainer.DisposeAsync().AsTask(), _mongoContainer.DisposeAsync().AsTask());
    }

    private async Task FlushRedisAsync()
    {
        var db = _redis.GetDatabase();
        await db.KeyDeleteAsync([
            "gw:{default}:win:global", "gw:{default}:demand:priorities",
            "gw:{default}:win:lane:payments", "gw:{default}:win:lane:default",
            "gw:instances:index", "gw:instances:gw-test-1",
            "gw:status:global", "gw:status:lanes", "gw:status:instances:gw-test-1"
        ]);
    }

    [Fact]
    public async Task RedisLua_Should_Enforce_25Tps_And_Return_Accurate_RetryAfterMs()
    {
        await FlushRedisAsync();
        var limiter = new RedisLuaRateLimiter(_redis, headroomTps: 0);
        var payments = new LaneConfig("payments", 8, 1, true, EnforcementMode.Enforce, new HashSet<string>(), []);

        var allowed = 0;
        QuotaDecision? firstDenied = null;

        for (var i = 0; i < 30; i++)
        {
            var d = await limiter.TryAcquireAsync(payments, 25, CancellationToken.None);
            if (d.IsAllowed)
                allowed++;
            else
                firstDenied ??= d;
        }

        Assert.Equal(25, allowed);
        Assert.NotNull(firstDenied);
        Assert.Equal(QuotaDecisionKind.DeniedGlobalLimit, firstDenied!.Value.Kind);
        Assert.InRange(firstDenied.Value.RetryAfterMs, 1, 1000);
    }

    [Fact]
    public async Task RedisLua_Shadow_Mode_Should_Not_Consume_Global_Window()
    {
        await FlushRedisAsync();
        var limiter = new RedisLuaRateLimiter(_redis, headroomTps: 0);
        var shadowLane = new LaneConfig("default", 2, 999, true, EnforcementMode.Shadow, new HashSet<string>(), []);
        var payments = new LaneConfig("payments", 8, 1, true, EnforcementMode.Enforce, new HashSet<string>(), []);

        for (var i = 0; i < 30; i++)
        {
            var d = await limiter.TryAcquireAsync(shadowLane, 25, CancellationToken.None);
            Assert.True(d.IsAllowed);
        }

        var globalCount = await _redis.GetDatabase().SortedSetLengthAsync("gw:{default}:win:global");
        Assert.Equal(0, globalCount);

        var payDecision = await limiter.TryAcquireAsync(payments, 25, CancellationToken.None);
        Assert.True(payDecision.IsAllowed);
    }

    [Fact]
    public async Task RedisLua_Headroom_Should_Protect_HighPriority_When_Active()
    {
        await FlushRedisAsync();
        var limiter = new RedisLuaRateLimiter(_redis, headroomTps: 5);
        var payments = new LaneConfig("payments", 8, 1, true, EnforcementMode.Enforce, new HashSet<string>(), []);
        var defaultLane = new LaneConfig("default", 2, 999, true, EnforcementMode.Enforce, new HashSet<string>(), []);

        // P1 registra demanda ativa
        Assert.True((await limiter.TryAcquireAsync(payments, 25, CancellationToken.None)).IsAllowed);

        // Default tenta consumir tudo: deve parar em globalMax - headroom (20), preservando 5 slots para P1
        var defaultAllowed = 0;
        for (var i = 0; i < 25; i++)
        {
            var d = await limiter.TryAcquireAsync(defaultLane, 25, CancellationToken.None);
            if (d.IsAllowed) defaultAllowed++;
        }

        Assert.Equal(19, defaultAllowed); // 1 (P1) + 19 (default) = 20; 5 slots reservados

        // P1 consegue usar imediatamente os slots reservados
        for (var i = 0; i < 5; i++)
        {
            Assert.True((await limiter.TryAcquireAsync(payments, 25, CancellationToken.None)).IsAllowed);
        }
    }

    [Fact]
    public async Task MongoConfigMutationStore_Should_Enforce_CAS_Archive_History_And_Rollback()
    {
        var opts = new MongoConfigOptions(_mongoContainer.GetConnectionString(), "gateway_int_db", "gateway_configs");
        var db = _mongo.GetDatabase(opts.DatabaseName);
        var activeColl = db.GetCollection<BsonDocument>(opts.CollectionName);
        var historyColl = db.GetCollection<BsonDocument>("gateway_config_history");

        await activeColl.DeleteManyAsync(FilterDefinition<BsonDocument>.Empty);
        await historyColl.DeleteManyAsync(FilterDefinition<BsonDocument>.Empty);

        var seedDoc = new BsonDocument
        {
            { "_id", "active_config" },
            { "configVersion", 1L },
            { "previousConfigVersion", BsonNull.Value },
            { "updatedBy", "seed" },
            { "updatedAt", DateTimeOffset.UtcNow.ToString("O") },
            { "globalMaxTps", 25 },
            { "safetyMarginTps", 0 },
            { "lanes", new BsonArray
                {
                    new BsonDocument { { "id", "payments" }, { "baseTps", 8 }, { "priority", 1 }, { "enabled", true }, { "enforcementMode", "enforce" } },
                    new BsonDocument { { "id", "default" }, { "baseTps", 2 }, { "priority", 999 }, { "enabled", true }, { "enforcementMode", "enforce" } }
                }
            }
        };
        await activeColl.InsertOneAsync(seedDoc);
        var histSeed = seedDoc.DeepClone().AsBsonDocument;
        histSeed.Remove("_id");
        await historyColl.InsertOneAsync(histSeed);

        var worker = new MongoConfigSyncWorker(_mongo, opts, new BasicGatewayTelemetry(), NullLogger<MongoConfigSyncWorker>.Instance);
        await worker.PollOnceAsync(CancellationToken.None);
        Assert.Equal(1, worker.ActiveConfigVersion);

        var store = new MongoConfigMutationStore(_mongo, opts, worker, NullLogger<MongoConfigMutationStore>.Instance);

        var v2 = new RawGatewayConfig(
            ConfigVersion: 2,
            ConfigHash: "",
            GlobalMaxTps: 25,
            SafetyMarginTps: 0,
            Lanes:
            [
                new RawLaneConfig("payments", 12, 1, true, "enforce", [], []),
                new RawLaneConfig("default", 2, 999, true, "enforce", [], [])
            ]);

        var updateOk = await store.UpdateConfigAsync(v2, expectedPreviousVersion: 1, "svc-readonly-ops", CancellationToken.None);
        Assert.True(updateOk.Succeeded);
        Assert.Equal(2, worker.ActiveConfigVersion);

        // Conflito CAS com versao antiga
        var conflict = await store.UpdateConfigAsync(v2 with { ConfigVersion = 3 }, expectedPreviousVersion: 1, "svc-readonly-ops", CancellationToken.None);
        Assert.False(conflict.Succeeded);
        Assert.Equal(409, conflict.StatusCode);

        // Historico e rollback para v1 (criando v3)
        var history = await store.GetHistoryAsync(10, CancellationToken.None);
        Assert.True(history.Count >= 2);

        var rb = await store.RollbackToVersionAsync(1, "svc-readonly-ops", CancellationToken.None);
        Assert.True(rb.Succeeded);
        Assert.Equal(3, worker.ActiveConfigVersion);
        Assert.Equal(8, worker.GetCurrentSnapshot()!.LanesById["payments"].BaseTps);

        // Status publisher valida gravacao em Redis com Exclude.Start e TTL em gw:instances:index
        await FlushRedisAsync();
        var publisher = new RedisStatusPublisher(
            _redis,
            worker,
            new LockFreeCircuitBreaker(),
            new AimdCeilingController(),
            NullLogger<RedisStatusPublisher>.Instance,
            "gw-test-1");
        await publisher.PublishOnceAsync(CancellationToken.None);

        var rdb = _redis.GetDatabase();
        Assert.False((await rdb.StringGetAsync("gw:status:global")).IsNullOrEmpty);
        Assert.False((await rdb.StringGetAsync("gw:status:instances:gw-test-1")).IsNullOrEmpty);
        Assert.False((await rdb.StringGetAsync("gw:status:lanes")).IsNullOrEmpty);
        Assert.NotNull(await rdb.KeyTimeToLiveAsync("gw:instances:index"));
    }

    [Fact]
    public async Task RedisLua_Should_Enforce_FairShare_Per_Client_And_MultiUpstream_Isolation()
    {
        await FlushRedisAsync();
        var db = _redis.GetDatabase();
        await db.KeyDeleteAsync([
            "gw:{partner-b}:win:global", "gw:{partner-b}:demand:priorities",
            "gw:{default}:win:lane:orders", "gw:{default}:win:lane:orders:client:svc-a", "gw:{default}:win:lane:orders:client:svc-b",
            "gw:{partner-b}:win:lane:partner-b-lane"
        ]);

        var limiter = new RedisLuaRateLimiter(_redis, headroomTps: 0);
        var orders = new LaneConfig("orders", 6, 2, true, EnforcementMode.Enforce, new HashSet<string>(), [], "default", MaxTpsPerClient: 2);
        var partnerB = new LaneConfig("partner-b-lane", 5, 1, true, EnforcementMode.Enforce, new HashSet<string>(), [], "partner-b");

        Assert.True((await limiter.TryAcquireAsync(orders, 25, CancellationToken.None, "svc-a")).IsAllowed);
        Assert.True((await limiter.TryAcquireAsync(orders, 25, CancellationToken.None, "svc-a")).IsAllowed);
        var aDenied = await limiter.TryAcquireAsync(orders, 25, CancellationToken.None, "svc-a");
        Assert.False(aDenied.IsAllowed);
        Assert.Equal(QuotaDecisionKind.DeniedClientQuota, aDenied.Kind);
        Assert.Equal("rate_limited_client_quota", aDenied.DecisionHeaderValue);

        // Another client in the same lane still succeeds
        Assert.True((await limiter.TryAcquireAsync(orders, 25, CancellationToken.None, "svc-b")).IsAllowed);

        // Named upstream uses its own global sliding window key
        Assert.True((await limiter.TryAcquireAsync(partnerB, 10, CancellationToken.None)).IsAllowed);
        Assert.Equal(1, await db.SortedSetLengthAsync("gw:{partner-b}:win:global"));
    }

    [Fact]
    public async Task RedisClusterAimd_Should_Coordinate_Reduction_RefreshTtl_And_Debounce_Recovery()
    {
        var db = _redis.GetDatabase();
        await db.KeyDeleteAsync(["gw:{default}:aimd:reduction", "gw:{default}:aimd:cooldown", "gw:{default}:aimd:recovery_cooldown"]);

        var localA = new AimdCeilingController(recoverySuccessThreshold: 2, maxReductionTps: 10, decreaseCooldownMs: 1000);
        var localB = new AimdCeilingController(recoverySuccessThreshold: 2, maxReductionTps: 10, decreaseCooldownMs: 1000);
        using var replicaA = new RedisClusterAimdController(_redis, localA, NullLogger<RedisClusterAimdController>.Instance, maxReductionTps: 10, decreaseCooldownMs: 1000, stateTtlSeconds: 30, recoveryCooldownMs: 1000);
        using var replicaB = new RedisClusterAimdController(_redis, localB, NullLogger<RedisClusterAimdController>.Instance, maxReductionTps: 10, decreaseCooldownMs: 1000, stateTtlSeconds: 30, recoveryCooldownMs: 1000);

        await replicaA.PropagateChangeAsync("default", decreased: true);
        Assert.Equal(2, replicaA.CurrentReductionTps);

        var synced = await replicaB.SyncFromRedisAsync("default");
        Assert.Equal(2, synced);
        Assert.Equal(2, replicaB.CurrentReductionTps);

        // Concurrent/immediate recovery from sibling replica is debounced by distributed recovery_cooldown
        await replicaA.PropagateChangeAsync("default", decreased: false);
        Assert.Equal(1, replicaA.CurrentReductionTps);
        await replicaB.PropagateChangeAsync("default", decreased: false);
        Assert.Equal(1, replicaB.CurrentReductionTps); // debounced (still 1, not 0)

        // TTL remains set on reduction key
        var ttl = await db.KeyTimeToLiveAsync("gw:{default}:aimd:reduction");
        Assert.NotNull(ttl);
        Assert.True(ttl!.Value.TotalSeconds > 10);
    }

    [Fact]
    public async Task MongoConfigSyncWorker_PubSub_Should_Reload_Immediately_On_Invalidation()
    {
        var opts = new MongoConfigOptions(_mongoContainer.GetConnectionString(), "gateway_pubsub_db", "gateway_configs", PollIntervalMs: 60_000);
        var db = _mongo.GetDatabase(opts.DatabaseName);
        var coll = db.GetCollection<BsonDocument>(opts.CollectionName);
        await coll.DeleteManyAsync(FilterDefinition<BsonDocument>.Empty);

        BsonDocument BuildDoc(long version, int payBase) => new()
        {
            { "_id", "active_config" },
            { "configVersion", version },
            { "globalMaxTps", 25 },
            { "safetyMarginTps", 0 },
            { "lanes", new BsonArray
                {
                    new BsonDocument { { "id", "payments" }, { "baseTps", payBase }, { "priority", 1 }, { "enabled", true }, { "enforcementMode", "enforce" } },
                    new BsonDocument { { "id", "default" }, { "baseTps", 2 }, { "priority", 999 }, { "enabled", true }, { "enforcementMode", "enforce" } }
                }
            }
        };

        await coll.InsertOneAsync(BuildDoc(1, 8));
        using var cts = new CancellationTokenSource();
        var worker = new MongoConfigSyncWorker(_mongo, opts, new BasicGatewayTelemetry(), NullLogger<MongoConfigSyncWorker>.Instance, _redis);
        await worker.PollOnceAsync(cts.Token);
        await worker.TrySubscribeInvalidationChannelAsync();
        Assert.Equal(1, worker.ActiveConfigVersion);

        await coll.ReplaceOneAsync(Builders<BsonDocument>.Filter.Eq("_id", "active_config"), BuildDoc(2, 14));
        await _redis.GetSubscriber().PublishAsync(RedisChannel.Literal(MongoConfigSyncWorker.ConfigInvalidateChannel), "2");

        var deadline = DateTime.UtcNow.AddSeconds(3);
        while (DateTime.UtcNow < deadline && worker.ActiveConfigVersion != 2)
        {
            await Task.Delay(25);
        }

        Assert.Equal(2, worker.ActiveConfigVersion);
        Assert.Equal(14, worker.GetCurrentSnapshot()!.LanesById["payments"].BaseTps);

        // Non-monotonic downgrade (v1 after v2) must be rejected keeping v2 active
        await coll.ReplaceOneAsync(Builders<BsonDocument>.Filter.Eq("_id", "active_config"), BuildDoc(1, 5));
        await worker.PollOnceAsync(cts.Token);
        Assert.Equal(2, worker.ActiveConfigVersion);
        Assert.Contains("Non-monotonic", worker.LastValidationError);
    }
}
