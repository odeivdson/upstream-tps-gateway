using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using Gateway.Application.Ports;
using Gateway.Domain.Models;
using StackExchange.Redis;

namespace Gateway.Infrastructure.RateLimiting;

/// <summary>
/// Executa o script Lua atomico de janela deslizante no Redis via EVALSHA com pool de buffers,
/// codigos inteiros de decisao (zero alocacao de string), prefixo unico por instancia (evita
/// colisao ZSET multi-replica), escopo multi-upstream normalizado e cache limitado por cliente.
/// </summary>
public sealed class RedisLuaRateLimiter
{
    public const int CodeAllowedOwn = 1;
    public const int CodeAllowedBorrowed = 2;
    public const int CodeDeniedGlobalLimit = 3;
    public const int CodeDeniedLaneDisabled = 4;
    public const int CodeDeniedClientQuota = 5;

    private const int MaxClientKeyCacheEntries = 2048;

    private static readonly RedisKey DefaultGlobalWindowKey = new("gw:{default}:win:global");
    private static readonly RedisKey DefaultDemandPrioritiesKey = new("gw:{default}:demand:priorities");
    private static readonly RedisValue OneValue = new("1");
    private static readonly RedisValue ZeroValue = new("0");

    private readonly IConnectionMultiplexer _redis;
    private readonly string _luaSource;
    private readonly int _headroomTps;
    private readonly IGatewayTelemetry? _telemetry;
    private readonly string _instancePrefix;

    private readonly ConcurrentDictionary<(string UpstreamId, string LaneId), RedisKey> _laneKeyCache = new();
    private readonly ConcurrentDictionary<ClientKeyId, RedisKey> _clientKeyCache = new();
    private readonly ConcurrentDictionary<string, UpstreamKeys> _upstreamKeyCache = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentBag<EvalBuffer> _pool3 = new();
    private readonly ConcurrentBag<EvalBuffer> _pool4 = new();

    private byte[]? _scriptSha1;
    private long _sequence;

    public RedisLuaRateLimiter(
        IConnectionMultiplexer redis,
        int headroomTps = 0,
        IGatewayTelemetry? telemetry = null,
        string? instanceId = null)
    {
        _redis = redis;
        _headroomTps = Math.Max(0, headroomTps);
        _telemetry = telemetry;
        _instancePrefix = string.IsNullOrWhiteSpace(instanceId)
            ? Guid.NewGuid().ToString("N")[..8]
            : instanceId.Trim().Replace(':', '_');
        _luaSource = LoadEmbeddedLuaScript();
    }

    public async ValueTask<QuotaDecision> TryAcquireAsync(
        LaneConfig lane,
        int effectiveGlobalMaxTps,
        CancellationToken cancellationToken,
        string? clientId = null)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var upstreamId = string.IsNullOrWhiteSpace(lane.UpstreamId)
            ? UpstreamConfig.DefaultUpstreamId
            : lane.UpstreamId.Trim().ToLowerInvariant();
        var normalizedLaneId = lane.Id.Trim().ToLowerInvariant();
        var upKeys = GetUpstreamKeys(upstreamId);
        var laneKey = _laneKeyCache.GetOrAdd((upstreamId, normalizedLaneId), static k => new RedisKey($"gw:{{{k.UpstreamId}}}:win:lane:{k.LaneId}"));
        var hasClientLimit = lane.MaxTpsPerClient is > 0 && !string.IsNullOrEmpty(clientId);
        var buffer = RentBuffer(hasClientLimit);

        var startTs = Stopwatch.GetTimestamp();
        var succeeded = false;
        try
        {
            var db = _redis.GetDatabase();
            var seq = Interlocked.Increment(ref _sequence);

            buffer.Keys[0] = upKeys.GlobalWindowKey;
            buffer.Keys[1] = laneKey;
            buffer.Keys[2] = upKeys.DemandPrioritiesKey;
            if (hasClientLimit)
            {
                var safeClientId = clientId!.Trim();
                var cacheKey = new ClientKeyId(upstreamId, normalizedLaneId, safeClientId);
                if (_clientKeyCache.Count >= MaxClientKeyCacheEntries && !_clientKeyCache.ContainsKey(cacheKey))
                {
                    TrimClientKeyCache();
                }

                buffer.Keys[3] = _clientKeyCache.GetOrAdd(
                    cacheKey,
                    static k => new RedisKey($"gw:{{{k.UpstreamId}}}:win:lane:{k.LaneId}:client:{k.ClientId}"));
            }

            buffer.Args[0] = effectiveGlobalMaxTps;
            buffer.Args[1] = normalizedLaneId;
            buffer.Args[2] = lane.BaseTps;
            buffer.Args[3] = lane.Priority;
            buffer.Args[4] = lane.Enabled ? OneValue : ZeroValue;
            buffer.Args[5] = _headroomTps;
            buffer.Args[6] = $"{_instancePrefix}-{seq}";
            buffer.Args[7] = lane.EnforcementMode == EnforcementMode.Shadow ? OneValue : ZeroValue;
            buffer.Args[8] = hasClientLimit ? lane.MaxTpsPerClient!.Value : 0;

            RedisResult result;
            var sha = Volatile.Read(ref _scriptSha1);
            if (sha is not null)
            {
                try
                {
                    result = await db.ScriptEvaluateAsync(sha, buffer.Keys, buffer.Args);
                }
                catch (RedisServerException ex) when (ex.Message.StartsWith("NOSCRIPT", StringComparison.OrdinalIgnoreCase))
                {
                    sha = await LoadScriptAsync();
                    result = await db.ScriptEvaluateAsync(sha, buffer.Keys, buffer.Args);
                }
            }
            else
            {
                sha = await LoadScriptAsync();
                result = await db.ScriptEvaluateAsync(sha, buffer.Keys, buffer.Args);
            }

            var rawResult = (RedisValue[]?)result;
            if (rawResult is null || rawResult.Length < 4)
            {
                throw new InvalidOperationException("Unexpected empty response from Redis Lua rate limiter.");
            }

            var allowed = (int)rawResult[0] == 1;
            var code = (int)rawResult[1];
            var remaining = (int)rawResult[2];
            var retryAfter = (int)rawResult[3];
            var retryAfterMs = rawResult.Length >= 5 ? (int)rawResult[4] : retryAfter * 1000;

            succeeded = true;

            var kind = code switch
            {
                CodeAllowedOwn => QuotaDecisionKind.AllowedOwn,
                CodeAllowedBorrowed => QuotaDecisionKind.AllowedBorrowed,
                CodeDeniedLaneDisabled => QuotaDecisionKind.DeniedLaneDisabled,
                CodeDeniedClientQuota => QuotaDecisionKind.DeniedClientQuota,
                _ => QuotaDecisionKind.DeniedGlobalLimit
            };

            var header = kind switch
            {
                QuotaDecisionKind.DeniedLaneDisabled => "lane_disabled",
                QuotaDecisionKind.DeniedClientQuota => "rate_limited_client_quota",
                QuotaDecisionKind.DeniedGlobalLimit => "rate_limited_redis",
                _ => "upstream_passthru"
            };

            return new QuotaDecision(allowed, kind, remaining, retryAfter, header, retryAfterMs);
        }
        finally
        {
            var elapsedMs = (Stopwatch.GetTimestamp() - startTs) * 1000.0 / Stopwatch.Frequency;
            _telemetry?.RecordRedisEvalDuration(upstreamId, elapsedMs, succeeded);
            ReturnBuffer(buffer, hasClientLimit);
        }
    }

    private void TrimClientKeyCache()
    {
        var removed = 0;
        var target = MaxClientKeyCacheEntries / 4;
        foreach (var key in _clientKeyCache.Keys)
        {
            if (_clientKeyCache.TryRemove(key, out _) && ++removed >= target)
            {
                break;
            }
        }
    }

    private EvalBuffer RentBuffer(bool withClientKey)
    {
        var pool = withClientKey ? _pool4 : _pool3;
        return pool.TryTake(out var buf)
            ? buf
            : new EvalBuffer(withClientKey ? 4 : 3, 9);
    }

    private void ReturnBuffer(EvalBuffer buffer, bool withClientKey)
    {
        var pool = withClientKey ? _pool4 : _pool3;
        if (pool.Count < 128)
        {
            pool.Add(buffer);
        }
    }

    private UpstreamKeys GetUpstreamKeys(string normalizedUpstreamId)
    {
        if (string.Equals(normalizedUpstreamId, UpstreamConfig.DefaultUpstreamId, StringComparison.Ordinal))
        {
            return new UpstreamKeys(DefaultGlobalWindowKey, DefaultDemandPrioritiesKey);
        }

        return _upstreamKeyCache.GetOrAdd(normalizedUpstreamId, static id =>
            new UpstreamKeys(
                new RedisKey($"gw:{{{id}}}:win:global"),
                new RedisKey($"gw:{{{id}}}:demand:priorities")));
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

    private readonly record struct ClientKeyId(string UpstreamId, string LaneId, string ClientId);
    private readonly record struct UpstreamKeys(RedisKey GlobalWindowKey, RedisKey DemandPrioritiesKey);

    private sealed class EvalBuffer(int keyCount, int argCount)
    {
        public readonly RedisKey[] Keys = new RedisKey[keyCount];
        public readonly RedisValue[] Args = new RedisValue[argCount];
    }
}
