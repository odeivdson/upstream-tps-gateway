using System.Threading.Channels;
using Gateway.Application.Ports;
using Gateway.Domain.Models;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace Gateway.Infrastructure.Resilience;

/// <summary>
/// Coordenador AIMD cluster-wide sobre Redis:
/// - Hot path permanece lock-free lendo o espelho local (AimdCeilingController).
/// - Reducoes por HTTP 429 (incluindo 429 sustentado no teto minimo para renovar TTL) e
///   recuperacoes por 2xx/3xx sao serializadas via Channel limitado e aplicadas atomicamente
///   com debounce distribuido via Redis Lua.
/// - Chaves sempre normalizadas em lowercase.
/// </summary>
public sealed class RedisClusterAimdController : IAimdController, IDisposable
{
    private const string AimdDecreaseLua = """
        local redKey = KEYS[1]
        local cdKey = KEYS[2]
        local maxRed = tonumber(ARGV[1])
        local cdMs = tonumber(ARGV[2])
        local ttlSec = tonumber(ARGV[3])

        local current = tonumber(redis.call("GET", redKey)) or 0
        if redis.call("EXISTS", cdKey) == 1 then
            if current > 0 then
                redis.call("EXPIRE", redKey, ttlSec)
            end
            return current
        end

        redis.call("SET", cdKey, "1", "PX", cdMs)
        local nextVal = current == 0 and 2 or (current * 2)
        if nextVal > maxRed then nextVal = maxRed end
        redis.call("SET", redKey, tostring(nextVal), "EX", ttlSec)
        return nextVal
        """;

    private const string AimdIncreaseLua = """
        local redKey = KEYS[1]
        local recCdKey = KEYS[2]
        local recCdMs = tonumber(ARGV[1])
        local ttlSec = tonumber(ARGV[2])

        local current = tonumber(redis.call("GET", redKey)) or 0
        if current <= 0 then
            return 0
        end

        if redis.call("EXISTS", recCdKey) == 1 then
            redis.call("EXPIRE", redKey, ttlSec)
            return current
        end

        redis.call("SET", recCdKey, "1", "PX", recCdMs)
        local nextVal = current - 1
        if nextVal <= 0 then
            redis.call("DEL", redKey)
            return 0
        end
        redis.call("SET", redKey, tostring(nextVal), "EX", ttlSec)
        return nextVal
        """;

    private readonly IConnectionMultiplexer _redis;
    private readonly AimdCeilingController _local;
    private readonly int _maxReductionTps;
    private readonly long _decreaseCooldownMs;
    private readonly long _recoveryCooldownMs;
    private readonly int _stateTtlSeconds;
    private readonly ILogger<RedisClusterAimdController> _logger;
    private readonly Channel<(string UpstreamId, bool Decreased)> _propagationChannel;
    private readonly CancellationTokenSource _disposeCts = new();
    private readonly Task _drainTask;
    private long _lastLocalEpoch;

    public RedisClusterAimdController(
        IConnectionMultiplexer redis,
        AimdCeilingController local,
        ILogger<RedisClusterAimdController> logger,
        int maxReductionTps = 10,
        long decreaseCooldownMs = 1000,
        int stateTtlSeconds = 60,
        long recoveryCooldownMs = 1000)
    {
        _redis = redis;
        _local = local;
        _logger = logger;
        _maxReductionTps = Math.Max(1, maxReductionTps);
        _decreaseCooldownMs = Math.Max(100, decreaseCooldownMs);
        _recoveryCooldownMs = Math.Max(100, recoveryCooldownMs);
        _stateTtlSeconds = Math.Max(10, stateTtlSeconds);

        _propagationChannel = Channel.CreateBounded<(string, bool)>(
            new BoundedChannelOptions(64)
            {
                SingleReader = true,
                FullMode = BoundedChannelFullMode.DropOldest
            });
        _drainTask = Task.Run(() => DrainPropagationsAsync(_disposeCts.Token));
    }

    public int CurrentReductionTps => _local.CurrentReductionTps;
    public int CurrentEffectiveMaxTps => _local.CurrentEffectiveMaxTps;

    public int GetReductionTps(string upstreamId) => _local.GetReductionTps(NormalizeId(upstreamId));

    public IReadOnlyDictionary<string, int> GetReductionSnapshot() => _local.GetReductionSnapshot();
    public IReadOnlyDictionary<string, int> GetEffectiveMaxSnapshot() => _local.GetEffectiveMaxSnapshot();

    public int GetEffectiveGlobalMaxTps(int configuredGlobalMaxTps, int safetyMarginTps) =>
        _local.GetEffectiveGlobalMaxTps(configuredGlobalMaxTps, safetyMarginTps);

    public int GetEffectiveGlobalMaxTps(string upstreamId, int configuredGlobalMaxTps, int safetyMarginTps) =>
        _local.GetEffectiveGlobalMaxTps(NormalizeId(upstreamId), configuredGlobalMaxTps, safetyMarginTps);

    public void RecordUpstreamStatus(int statusCode) =>
        RecordUpstreamStatus(UpstreamConfig.DefaultUpstreamId, statusCode);

    public void RecordUpstreamStatus(string upstreamId, int statusCode)
    {
        var normalized = NormalizeId(upstreamId);
        var changed = _local.TryRecordUpstreamStatus(normalized, statusCode, out var decreased, out _, out var sustainedThrottle);
        if (changed || sustainedThrottle)
        {
            if (decreased)
            {
                Interlocked.Increment(ref _lastLocalEpoch);
            }
            _propagationChannel.Writer.TryWrite((normalized, decreased));
        }
    }

    public async Task<int?> SyncFromRedisAsync(string upstreamId, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!_redis.IsConnected)
            return null;

        var normalized = NormalizeId(upstreamId);
        try
        {
            var epochBefore = Volatile.Read(ref _lastLocalEpoch);
            var db = _redis.GetDatabase();
            var val = await db.StringGetAsync(GetReductionKey(normalized));
            var clusterReduction = val.IsNullOrEmpty ? 0 : (int)val;

            // Nao sobrescreve reducao local mais recente emitida durante o roundtrip Redis
            if (Volatile.Read(ref _lastLocalEpoch) == epochBefore)
            {
                _local.ApplyClusterReduction(normalized, clusterReduction);
            }
            return clusterReduction;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogDebug("AIMD cluster sync skipped for upstream '{UpstreamId}': {Message}", normalized, ex.Message);
            return null;
        }
    }

    public async Task SyncAllFromRedisAsync(IEnumerable<string>? additionalUpstreamIds = null, CancellationToken cancellationToken = default)
    {
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var upstreamId in _local.TrackedUpstreamIds())
        {
            if (seen.Add(NormalizeId(upstreamId)))
            {
                await SyncFromRedisAsync(upstreamId, cancellationToken);
            }
        }

        if (additionalUpstreamIds is not null)
        {
            foreach (var upstreamId in additionalUpstreamIds)
            {
                if (seen.Add(NormalizeId(upstreamId)))
                {
                    await SyncFromRedisAsync(upstreamId, cancellationToken);
                }
            }
        }
    }

    public async Task PropagateChangeAsync(string upstreamId, bool decreased)
    {
        if (!_redis.IsConnected)
            return;

        var normalized = NormalizeId(upstreamId);
        try
        {
            var db = _redis.GetDatabase();
            var redKey = GetReductionKey(normalized);
            RedisResult result;
            if (decreased)
            {
                var cdKey = GetCooldownKey(normalized);
                result = await db.ScriptEvaluateAsync(
                    AimdDecreaseLua,
                    [redKey, cdKey],
                    [_maxReductionTps, _decreaseCooldownMs, _stateTtlSeconds]);
            }
            else
            {
                var recCdKey = GetRecoveryCooldownKey(normalized);
                result = await db.ScriptEvaluateAsync(
                    AimdIncreaseLua,
                    [redKey, recCdKey],
                    [_recoveryCooldownMs, _stateTtlSeconds]);
            }

            if (!result.IsNull)
            {
                var authoritative = (int)result;
                _local.ApplyClusterReduction(normalized, authoritative);
            }
        }
        catch (Exception ex)
        {
            _logger.LogDebug("AIMD cluster propagate skipped for upstream '{UpstreamId}': {Message}", normalized, ex.Message);
        }
    }

    private async Task DrainPropagationsAsync(CancellationToken ct)
    {
        try
        {
            await foreach (var (upstreamId, decreased) in _propagationChannel.Reader.ReadAllAsync(ct))
            {
                await PropagateChangeAsync(upstreamId, decreased);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Shutdown normal
        }
    }

    public void Dispose()
    {
        _propagationChannel.Writer.TryComplete();
        _disposeCts.Cancel();
        try
        {
            _drainTask.Wait(TimeSpan.FromSeconds(1));
        }
        catch
        {
            // Best-effort drain on dispose
        }
        _disposeCts.Dispose();
    }

    private static string NormalizeId(string? upstreamId) =>
        string.IsNullOrWhiteSpace(upstreamId) ? UpstreamConfig.DefaultUpstreamId : upstreamId.Trim().ToLowerInvariant();

    public static RedisKey GetReductionKey(string upstreamId)
    {
        var id = NormalizeId(upstreamId);
        return new RedisKey($"gw:{{{id}}}:aimd:reduction");
    }

    public static RedisKey GetCooldownKey(string upstreamId)
    {
        var id = NormalizeId(upstreamId);
        return new RedisKey($"gw:{{{id}}}:aimd:cooldown");
    }

    public static RedisKey GetRecoveryCooldownKey(string upstreamId)
    {
        var id = NormalizeId(upstreamId);
        return new RedisKey($"gw:{{{id}}}:aimd:recovery_cooldown");
    }
}
