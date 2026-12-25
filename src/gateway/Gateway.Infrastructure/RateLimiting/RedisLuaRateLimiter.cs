using System.Collections.Concurrent;
using System.Reflection;
using Gateway.Domain.Models;
using StackExchange.Redis;

namespace Gateway.Infrastructure.RateLimiting;

/// <summary>
/// Executa o script Lua atomico de janela deslizante no Redis via EVALSHA (LoadedLuaScript).
/// </summary>
public sealed class RedisLuaRateLimiter
{
    private static readonly RedisKey GlobalWindowKey = new("gw:win:global");
    private static readonly RedisKey DemandPrioritiesKey = new("gw:demand:priorities");

    private readonly IConnectionMultiplexer _redis;
    private readonly string _luaSource;
    private readonly int _headroomTps;
    private readonly ConcurrentDictionary<string, RedisKey> _laneKeyCache = new(StringComparer.OrdinalIgnoreCase);

    private byte[]? _scriptSha1;
    private long _sequence;

    public RedisLuaRateLimiter(IConnectionMultiplexer redis, int headroomTps = 0)
    {
        _redis = redis;
        _headroomTps = Math.Max(0, headroomTps);
        _luaSource = LoadEmbeddedLuaScript();
    }

    public async ValueTask<QuotaDecision> TryAcquireAsync(
        LaneConfig lane,
        int effectiveGlobalMaxTps,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var db = _redis.GetDatabase();
        var seq = Interlocked.Increment(ref _sequence);
        var laneKey = _laneKeyCache.GetOrAdd(lane.Id, static id => new RedisKey($"gw:win:lane:{id}"));

        var keys = new RedisKey[]
        {
            GlobalWindowKey,
            laneKey,
            DemandPrioritiesKey
        };

        var args = new RedisValue[]
        {
            effectiveGlobalMaxTps,
            lane.Id,
            lane.BaseTps,
            lane.Priority,
            lane.Enabled ? "1" : "0",
            _headroomTps,
            seq,
            lane.EnforcementMode == EnforcementMode.Shadow ? "1" : "0"
        };

        RedisResult result;
        var sha = Volatile.Read(ref _scriptSha1);
        if (sha is not null)
        {
            try
            {
                result = await db.ScriptEvaluateAsync(sha, keys, args);
            }
            catch (RedisServerException ex) when (ex.Message.StartsWith("NOSCRIPT", StringComparison.OrdinalIgnoreCase))
            {
                sha = await LoadScriptAsync();
                result = await db.ScriptEvaluateAsync(sha, keys, args);
            }
        }
        else
        {
            sha = await LoadScriptAsync();
            result = await db.ScriptEvaluateAsync(sha, keys, args);
        }

        var rawResult = (RedisValue[]?)result;
        if (rawResult is null || rawResult.Length < 4)
        {
            throw new InvalidOperationException("Unexpected empty response from Redis Lua rate limiter.");
        }

        var allowed = (int)rawResult[0] == 1;
        var code = rawResult[1].ToString();
        var remaining = (int)rawResult[2];
        var retryAfter = (int)rawResult[3];
        var retryAfterMs = rawResult.Length >= 5 ? (int)rawResult[4] : retryAfter * 1000;

        var kind = code switch
        {
            "ALLOWED_OWN" => QuotaDecisionKind.AllowedOwn,
            "ALLOWED_BORROWED" => QuotaDecisionKind.AllowedBorrowed,
            "DENIED_LANE_DISABLED" => QuotaDecisionKind.DeniedLaneDisabled,
            _ => QuotaDecisionKind.DeniedGlobalLimit
        };

        var header = kind switch
        {
            QuotaDecisionKind.DeniedLaneDisabled => "lane_disabled",
            QuotaDecisionKind.DeniedGlobalLimit => "rate_limited_redis",
            _ => "upstream_passthru"
        };

        return new QuotaDecision(allowed, kind, remaining, retryAfter, header, retryAfterMs);
    }

    private async Task<byte[]> LoadScriptAsync()
    {
        var endpoints = _redis.GetEndPoints();
        IServer? fallback = null;
        foreach (var ep in endpoints)
        {
            var candidate = _redis.GetServer(ep);
            if (!candidate.IsConnected)
                continue;

            fallback ??= candidate;
            if (!candidate.IsReplica)
            {
                var loadedPrimary = await candidate.ScriptLoadAsync(_luaSource);
                Interlocked.Exchange(ref _scriptSha1, loadedPrimary);
                return loadedPrimary;
            }
        }

        if (fallback is not null)
        {
            var loaded = await fallback.ScriptLoadAsync(_luaSource);
            Interlocked.Exchange(ref _scriptSha1, loaded);
            return loaded;
        }

        if (endpoints.Length > 0)
        {
            var server = _redis.GetServer(endpoints[0]);
            var loaded = await server.ScriptLoadAsync(_luaSource);
            Interlocked.Exchange(ref _scriptSha1, loaded);
            return loaded;
        }

        throw new InvalidOperationException("No Redis endpoints available to load Lua script.");
    }

    private static string LoadEmbeddedLuaScript()
    {
        var assembly = Assembly.GetExecutingAssembly();
        const string resourceName = "Gateway.Infrastructure.RateLimiting.tps_sliding_window.lua";
        using var stream = assembly.GetManifestResourceStream(resourceName)
            ?? throw new InvalidOperationException($"Embedded Lua script '{resourceName}' not found.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
