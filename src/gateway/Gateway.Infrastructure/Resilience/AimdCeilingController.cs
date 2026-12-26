using System.Collections.Concurrent;
using Gateway.Application.Ports;
using Gateway.Domain.Models;
using Microsoft.Extensions.Logging;

namespace Gateway.Infrastructure.Resilience;

/// <summary>
/// Controlador AIMD (Additive Increase / Multiplicative Decrease) lock-free com suporte a
/// multiplos upstreams e logs estruturados nas transicoes de reducao/recuperacao.
/// </summary>
public sealed class AimdCeilingController : IAimdController
{
    private readonly int _recoverySuccessThreshold;
    private readonly int _maxReductionTps;
    private readonly long _decreaseCooldownMs;
    private readonly Func<long> _tickProvider;
    private readonly ILogger? _logger;
    private readonly UpstreamAimdState _defaultState = new();
    private readonly ConcurrentDictionary<string, UpstreamAimdState> _upstreamStates = new(StringComparer.OrdinalIgnoreCase);

    public AimdCeilingController(
        int recoverySuccessThreshold = 50,
        int maxReductionTps = 10,
        long decreaseCooldownMs = 0,
        Func<long>? tickProvider = null,
        ILogger? logger = null)
    {
        _recoverySuccessThreshold = Math.Max(1, recoverySuccessThreshold);
        _maxReductionTps = Math.Max(1, maxReductionTps);
        _decreaseCooldownMs = Math.Max(0, decreaseCooldownMs);
        _tickProvider = tickProvider ?? (() => Environment.TickCount64);
        _logger = logger;
    }

    public int CurrentReductionTps => Volatile.Read(ref _defaultState.ReductionTps);

    public int CurrentEffectiveMaxTps
    {
        get
        {
            var baseEffective = Math.Max(1, Volatile.Read(ref _defaultState.LastConfiguredGlobalMax) - Volatile.Read(ref _defaultState.LastSafetyMargin));
            return Math.Max(1, baseEffective - Volatile.Read(ref _defaultState.ReductionTps));
        }
    }

    public int GetReductionTps(string upstreamId) => Volatile.Read(ref GetState(upstreamId).ReductionTps);

    public int GetEffectiveGlobalMaxTps(int configuredGlobalMaxTps, int safetyMarginTps) =>
        GetEffectiveGlobalMaxTps(UpstreamConfig.DefaultUpstreamId, configuredGlobalMaxTps, safetyMarginTps);

    public int GetEffectiveGlobalMaxTps(string upstreamId, int configuredGlobalMaxTps, int safetyMarginTps)
    {
        var state = GetState(upstreamId);
        Volatile.Write(ref state.LastConfiguredGlobalMax, configuredGlobalMaxTps);
        Volatile.Write(ref state.LastSafetyMargin, Math.Max(0, safetyMarginTps));
        var baseEffective = Math.Max(1, configuredGlobalMaxTps - Math.Max(0, safetyMarginTps));
        var reduction = Volatile.Read(ref state.ReductionTps);
        return Math.Max(1, baseEffective - reduction);
    }

    public void RecordUpstreamStatus(int statusCode) =>
        RecordUpstreamStatus(UpstreamConfig.DefaultUpstreamId, statusCode);

    public void RecordUpstreamStatus(string upstreamId, int statusCode)
    {
        TryRecordUpstreamStatus(upstreamId, statusCode, out _, out _);
    }

    /// <summary>
    /// Registra o status HTTP e indica se houve transicao efetiva no <c>reductionTps</c>
    /// (usado pelo coordenador Redis cluster-wide para propagar apenas mudancas reais).
    /// </summary>
    public bool TryRecordUpstreamStatus(string upstreamId, int statusCode, out bool decreased, out int newReduction)
    {
        return TryRecordUpstreamStatus(upstreamId, statusCode, out decreased, out newReduction, out _);
    }

    /// <summary>
    /// Registra o status HTTP indicando mudanca efetiva e tambem se houve 429 fora do cooldown
    /// (mesmo quando ja no limite maxReductionTps, para renovar TTL no Redis cluster-wide).
    /// </summary>
    public bool TryRecordUpstreamStatus(
        string upstreamId,
        int statusCode,
        out bool decreased,
        out int newReduction,
        out bool sustainedThrottle)
    {
        decreased = false;
        sustainedThrottle = false;
        var state = GetState(upstreamId);
        newReduction = Volatile.Read(ref state.ReductionTps);

        if (statusCode == 429)
        {
            Volatile.Write(ref state.ConsecutiveHealthy, 0);

            if (_decreaseCooldownMs > 0)
            {
                var now = _tickProvider();
                var last = Volatile.Read(ref state.LastDecreaseTick);
                if (last != long.MinValue && (now - last) < _decreaseCooldownMs)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref state.LastDecreaseTick, now, last) != last)
                {
                    return false;
                }
            }

            int current, next;
            do
            {
                current = Volatile.Read(ref state.ReductionTps);
                next = Math.Min(_maxReductionTps, current == 0 ? 2 : current * 2);
            } while (Interlocked.CompareExchange(ref state.ReductionTps, next, current) != current);

            decreased = true;
            sustainedThrottle = (next == current && current > 0);
            newReduction = next;
            if (next != current)
            {
                _logger?.LogWarning(
                    "AIMD decreased ceiling for upstream '{UpstreamId}' after HTTP 429: reductionTps {Old} -> {New}.",
                    upstreamId, current, next);
            }
            return next != current;
        }

        if (statusCode is >= 200 and < 400)
        {
            var currentReduction = Volatile.Read(ref state.ReductionTps);
            if (currentReduction <= 0)
                return false;

            var streak = Interlocked.Increment(ref state.ConsecutiveHealthy);
            if (streak >= _recoverySuccessThreshold &&
                Interlocked.CompareExchange(ref state.ConsecutiveHealthy, 0, streak) == streak)
            {
                int current, next;
                do
                {
                    current = Volatile.Read(ref state.ReductionTps);
                    next = Math.Max(0, current - 1);
                } while (Interlocked.CompareExchange(ref state.ReductionTps, next, current) != current);

                newReduction = next;
                if (next != current)
                {
                    _logger?.LogInformation(
                        "AIMD recovered ceiling for upstream '{UpstreamId}': reductionTps {Old} -> {New}.",
                        upstreamId, current, next);
                }
                return next != current;
            }
        }

        return false;
    }

    public void ApplyClusterReduction(string upstreamId, int clusterReduction)
    {
        var bounded = Math.Clamp(clusterReduction, 0, _maxReductionTps);
        var state = GetState(upstreamId);
        var previous = Interlocked.Exchange(ref state.ReductionTps, bounded);
        if (previous != bounded)
        {
            _logger?.LogInformation(
                "AIMD synced cluster reduction for upstream '{UpstreamId}': {Old} -> {New}.",
                upstreamId, previous, bounded);
        }
    }

    public IReadOnlyDictionary<string, int> GetReductionSnapshot()
    {
        var result = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
        {
            [UpstreamConfig.DefaultUpstreamId] = Volatile.Read(ref _defaultState.ReductionTps)
        };
        foreach (var kv in _upstreamStates)
        {
            result[kv.Key] = Volatile.Read(ref kv.Value.ReductionTps);
        }
        return result;
    }

    public IReadOnlyDictionary<string, int> GetEffectiveMaxSnapshot()
    {
        var result = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
        {
            [UpstreamConfig.DefaultUpstreamId] = CurrentEffectiveMaxTps
        };
        foreach (var kv in _upstreamStates)
        {
            var baseEff = Math.Max(1, Volatile.Read(ref kv.Value.LastConfiguredGlobalMax) - Volatile.Read(ref kv.Value.LastSafetyMargin));
            result[kv.Key] = Math.Max(1, baseEff - Volatile.Read(ref kv.Value.ReductionTps));
        }
        return result;
    }

    public IEnumerable<string> TrackedUpstreamIds()
    {
        yield return UpstreamConfig.DefaultUpstreamId;
        foreach (var id in _upstreamStates.Keys)
        {
            if (!string.Equals(id, UpstreamConfig.DefaultUpstreamId, StringComparison.OrdinalIgnoreCase))
                yield return id;
        }
    }

    private UpstreamAimdState GetState(string upstreamId)
    {
        if (string.IsNullOrWhiteSpace(upstreamId) ||
            string.Equals(upstreamId, UpstreamConfig.DefaultUpstreamId, StringComparison.OrdinalIgnoreCase))
        {
            return _defaultState;
        }

        return _upstreamStates.GetOrAdd(upstreamId.Trim().ToLowerInvariant(), static _ => new UpstreamAimdState());
    }

    private sealed class UpstreamAimdState
    {
        public int ReductionTps;
        public int ConsecutiveHealthy;
        public int LastConfiguredGlobalMax = 25;
        public int LastSafetyMargin;
        public long LastDecreaseTick = long.MinValue;
    }
}
