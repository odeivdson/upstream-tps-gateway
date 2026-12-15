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

            // 1. Heartbeat desta instancia (TTL = 3s) + contagem de replicas ativas via SET/SCAN leve
            var heartbeatKey = $"gw:instances:{_instanceId}";
            await db.StringSetAsync(heartbeatKey, nowMs.ToString(), TimeSpan.FromSeconds(3));
            await db.SetAddAsync("gw:instances:index", _instanceId);

            var members = await db.SetMembersAsync("gw:instances:index");
            var activeReplicas = 0;
            foreach (var member in members)
            {
                if (await db.KeyExistsAsync($"gw:instances:{member}"))
                {
                    activeReplicas++;
                }
                else
                {
                    await db.SetRemoveAsync("gw:instances:index", member);
                }
            }

            if (activeReplicas > 0)
            {
                Volatile.Write(ref _lastValidReplicaCount, activeReplicas);
            }

            var snapshot = _snapshotProvider.GetCurrentSnapshot();
            if (snapshot is null)
                return;

            // 2. Publica status global online (gw:status:global)
            var effectiveMax = _aimd.GetEffectiveGlobalMaxTps(snapshot.GlobalMaxTps, snapshot.SafetyMarginTps);
            var globalPayload = JsonSerializer.Serialize(new
            {
                globalMaxTps = snapshot.GlobalMaxTps,
                effectiveGlobalMaxTps = effectiveMax,
                activeConfigVersion = _snapshotProvider.ActiveConfigVersion,
                lastRejectedVersion = _snapshotProvider.LastRejectedVersion,
                lastValidationError = _snapshotProvider.LastValidationError,
                circuitBreakerState = _circuitBreaker.CurrentState.ToString(),
                activeReplicas = GetActiveReplicaCount(),
                updatedAtUtc = DateTimeOffset.UtcNow
            });

            await db.StringSetAsync("gw:status:global", globalPayload, TimeSpan.FromSeconds(5));

            // 3. Publica status online por lane (gw:status:lanes)
            var laneStatuses = new List<object>(snapshot.Lanes.Count);
            foreach (var lane in snapshot.Lanes)
            {
                var currentCount = (int)await db.SortedSetLengthAsync(
                    $"gw:win:lane:{lane.Id}",
                    cutoff,
                    double.PositiveInfinity);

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
            await db.StringSetAsync("gw:status:lanes", lanesPayload, TimeSpan.FromSeconds(5));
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
            if (endpoints.Length > 0)
            {
                var serverTime = await _redis.GetServer(endpoints[0]).TimeAsync();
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
