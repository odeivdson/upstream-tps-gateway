using System.Text.Json;
using Gateway.Application.Ports;
using Gateway.Infrastructure.Resilience;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace Gateway.Infrastructure.Telemetry;

/// <summary>
/// Worker em background (250-500 ms) que publica no Redis:
/// - gw:instances:{id} (TTL = 3s) para descoberta dinamica de replicaCount
/// - gw:status:global e gw:status:lanes (TTL = 5s) para consulta O(1) por leitores externos
/// </summary>
public sealed class RedisStatusPublisher : BackgroundService, IReplicaDiscovery
{
    private readonly IConnectionMultiplexer _redis;
    private readonly ISnapshotProvider _snapshotProvider;
    private readonly LockFreeCircuitBreaker _circuitBreaker;
    private readonly IAimdController _aimd;
    private readonly ILogger<RedisStatusPublisher> _logger;
    private readonly string _instanceId;
    private readonly int _fallbackReplicaCount;
    private readonly int _publishIntervalMs;
    private readonly RedisClusterAimdController? _clusterAimd;

    private int _lastValidReplicaCount;

    public RedisStatusPublisher(
        IConnectionMultiplexer redis,
        ISnapshotProvider snapshotProvider,
        LockFreeCircuitBreaker circuitBreaker,
        IAimdController aimd,
        ILogger<RedisStatusPublisher> logger,
        string instanceId,
        int fallbackReplicaCount = 1,
        int publishIntervalMs = 350)
    {
        _redis = redis;
        _snapshotProvider = snapshotProvider;
        _circuitBreaker = circuitBreaker;
        _aimd = aimd;
        _clusterAimd = aimd as RedisClusterAimdController;
        _logger = logger;
        _instanceId = instanceId;
        _fallbackReplicaCount = Math.Max(1, fallbackReplicaCount);
        _lastValidReplicaCount = _fallbackReplicaCount;
        _publishIntervalMs = Math.Clamp(publishIntervalMs, 200, 1000);
    }

    public int GetActiveReplicaCount() => Math.Max(1, Volatile.Read(ref _lastValidReplicaCount));

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(_publishIntervalMs));
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            await PublishOnceAsync(stoppingToken);
        }
    }

    public async Task PublishOnceAsync(CancellationToken cancellationToken)
    {
        try
        {
            if (!_redis.IsConnected)
                return;

            var db = _redis.GetDatabase();
            var nowMs = await GetRedisServerTimeMsAsync(db);
            var cutoff = nowMs - 1000;

            // 1. Heartbeat desta instancia (TTL = 3s) + indice com TTL de 5m
            var heartbeatKey = $"gw:instances:{_instanceId}";
            var batch = db.CreateBatch();
            var setHbTask = batch.StringSetAsync(heartbeatKey, nowMs.ToString(), TimeSpan.FromSeconds(3));
            var addIdxTask = batch.SetAddAsync("gw:instances:index", _instanceId);
            var expireIdxTask = batch.KeyExpireAsync("gw:instances:index", TimeSpan.FromMinutes(5));
            batch.Execute();
            await Task.WhenAll(setHbTask, addIdxTask, expireIdxTask);

            var members = await db.SetMembersAsync("gw:instances:index");
            var existBatch = db.CreateBatch();
            var existTasks = new (RedisValue Member, Task<bool> Exists)[members.Length];
            for (var i = 0; i < members.Length; i++)
            {
                existTasks[i] = (members[i], existBatch.KeyExistsAsync($"gw:instances:{members[i]}"));
            }
            existBatch.Execute();

            var activeReplicas = 0;
            var removeTasks = new List<Task>();
            foreach (var (member, existsTask) in existTasks)
            {
                if (await existsTask)
                {
                    activeReplicas++;
                }
                else
                {
                    removeTasks.Add(db.SetRemoveAsync("gw:instances:index", member));
                }
            }
            if (removeTasks.Count > 0)
            {
                await Task.WhenAll(removeTasks);
            }

            if (activeReplicas > 0)
            {
                Volatile.Write(ref _lastValidReplicaCount, activeReplicas);
            }

            var snapshot = _snapshotProvider.GetCurrentSnapshot();

            if (_clusterAimd is not null)
            {
                await _clusterAimd.SyncAllFromRedisAsync(snapshot?.Upstreams.Select(u => u.Id), cancellationToken);
            }

            if (snapshot is null)
                return;

            // 2. Publica status global online (gw:status:global) e status por instancia (gw:status:instances:{id})
            var effectiveMax = _aimd.GetEffectiveGlobalMaxTps(snapshot.GlobalMaxTps, snapshot.SafetyMarginTps);
            var globalPayload = JsonSerializer.Serialize(new
            {
                instanceId = _instanceId,
                globalMaxTps = snapshot.GlobalMaxTps,
                effectiveGlobalMaxTps = effectiveMax,
                activeConfigVersion = _snapshotProvider.ActiveConfigVersion,
                lastRejectedVersion = _snapshotProvider.LastRejectedVersion,
                lastValidationError = _snapshotProvider.LastValidationError,
                circuitBreakerState = _circuitBreaker.CurrentState.ToString(),
                activeReplicas = GetActiveReplicaCount(),
                updatedAtUtc = DateTimeOffset.UtcNow
            });

            // 3. Consulta contagens por lane em batch (Exclude.Start para casar com eviction <= cutoff do Lua)
            var laneBatch = db.CreateBatch();
            var laneCountTasks = new Task<long>[snapshot.Lanes.Count];
            for (var i = 0; i < snapshot.Lanes.Count; i++)
            {
                var lane = snapshot.Lanes[i];
                var upstreamId = string.IsNullOrWhiteSpace(lane.UpstreamId)
                    ? Gateway.Domain.Models.UpstreamConfig.DefaultUpstreamId
                    : lane.UpstreamId.Trim().ToLowerInvariant();
                var normalizedLaneId = lane.Id.Trim().ToLowerInvariant();
                laneCountTasks[i] = laneBatch.SortedSetLengthAsync(
                    $"gw:{{{upstreamId}}}:win:lane:{normalizedLaneId}",
                    cutoff,
                    double.PositiveInfinity,
                    Exclude.Start);
            }
            laneBatch.Execute();
            await Task.WhenAll(laneCountTasks);

            var laneStatuses = new List<object>(snapshot.Lanes.Count);
            for (var i = 0; i < snapshot.Lanes.Count; i++)
            {
                var lane = snapshot.Lanes[i];
                var currentCount = (int)laneCountTasks[i].Result;
                var borrowed = Math.Max(0, currentCount - lane.BaseTps);
                laneStatuses.Add(new
                {
                    laneId = lane.Id,
                    baseTps = lane.BaseTps,
                    priority = lane.Priority,
                    enabled = lane.Enabled,
                    enforcementMode = lane.EnforcementMode.ToString().ToLowerInvariant(),
                    current1sTps = currentCount,
                    borrowedTps = borrowed
                });
            }

            var lanesPayload = JsonSerializer.Serialize(laneStatuses);

            var pubBatch = db.CreateBatch();
            var p1 = pubBatch.StringSetAsync($"gw:status:instances:{_instanceId}", globalPayload, TimeSpan.FromSeconds(5));
            var p2 = pubBatch.StringSetAsync("gw:status:global", globalPayload, TimeSpan.FromSeconds(5));
            var p3 = pubBatch.StringSetAsync("gw:status:lanes", lanesPayload, TimeSpan.FromSeconds(5));
            pubBatch.Execute();
            await Task.WhenAll(p1, p2, p3);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogDebug("Redis status publish skipped: {Message}", ex.Message);
        }
    }

    private async Task<long> GetRedisServerTimeMsAsync(IDatabase db)
    {
        try
        {
            var endpoints = _redis.GetEndPoints();
            foreach (var ep in endpoints)
            {
                var server = _redis.GetServer(ep);
                if (!server.IsConnected)
                    continue;

                var serverTime = await server.TimeAsync();
                return new DateTimeOffset(serverTime, TimeSpan.Zero).ToUnixTimeMilliseconds();
            }
        }
        catch
        {
            // Fallback para relogio local caso comando TIME falhe
        }
        return DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    }
}
