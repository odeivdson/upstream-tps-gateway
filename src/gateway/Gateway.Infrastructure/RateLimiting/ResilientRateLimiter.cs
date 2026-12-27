using System.Collections.Concurrent;
using Gateway.Application.Ports;
using Gateway.Domain.Models;
using Gateway.Domain.Quotas;
using Gateway.Infrastructure.Resilience;

namespace Gateway.Infrastructure.RateLimiting;

/// <summary>
/// Coordenador resiliente de TPS que integra:
/// - Redis Lua atomico quando o circuito esta Closed (com multi-upstream e fair-share por clientId)
/// - LockFreeCircuitBreaker com cooldown anti-split-brain
/// - FastCircularWindowLimiter pre-alocado por upstream/lane e por cliente no fallback local
/// - AIMD por upstream (coordenado via Redis quando configurado)
/// - Modo Shadow (dry-run) marcando would_rate_limit sem bloquear nem consumir slots globais
/// </summary>
public sealed class ResilientRateLimiter : IRateLimiter
{
    private const int MaxLocalClientLimiters = 256;

    private readonly RedisLuaRateLimiter _redisLimiter;
    private readonly LockFreeCircuitBreaker _circuitBreaker;
    private readonly IAimdController _aimd;
    private readonly IReplicaDiscovery _replicaDiscovery;
    private readonly IGatewayTelemetry _telemetry;

    private readonly object _rebuildLock = new();
    private readonly ConcurrentDictionary<string, LocalLimiterTable> _cachedLocalTables = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, ClientLimiterEntry> _clientLimiters = new(StringComparer.OrdinalIgnoreCase);

    public ResilientRateLimiter(
        RedisLuaRateLimiter redisLimiter,
        LockFreeCircuitBreaker circuitBreaker,
        IAimdController aimd,
        IReplicaDiscovery replicaDiscovery,
        IGatewayTelemetry telemetry)
    {
        _redisLimiter = redisLimiter;
        _circuitBreaker = circuitBreaker;
        _aimd = aimd;
        _replicaDiscovery = replicaDiscovery;
        _telemetry = telemetry;
    }

    public async ValueTask<QuotaDecision> TryAcquireAsync(
        GatewaySnapshot snapshot,
        LaneConfig lane,
        CancellationToken cancellationToken,
        string? clientId = null)
    {
        if (!lane.Enabled)
        {
            return new QuotaDecision(false, QuotaDecisionKind.DeniedLaneDisabled, 0, 1, "lane_disabled");
        }

        var upstream = snapshot.ResolveUpstream(lane);
        var upstreamId = NormalizeUpstreamId(upstream?.Id ?? lane.UpstreamId);
        var configuredMax = upstream?.GlobalMaxTps ?? snapshot.GlobalMaxTps;
        var safetyMargin = upstream?.SafetyMarginTps ?? snapshot.SafetyMarginTps;
        var effectiveGlobalMax = _aimd.GetEffectiveGlobalMaxTps(upstreamId, configuredMax, safetyMargin);

        if (_circuitBreaker.IsInCooldown)
        {
            return ApplyEnforcementMode(lane, EvaluateLocal(snapshot, lane, upstreamId, effectiveGlobalMax, clientId));
        }

        if (_circuitBreaker.TryEnter(out var isProbe, out var probeToken))
        {
            var probeSettled = false;
            try
            {
                var evalCt = isProbe ? CancellationToken.None : cancellationToken;
                var decision = await _redisLimiter.TryAcquireAsync(lane, effectiveGlobalMax, evalCt, clientId);
                _circuitBreaker.RecordSuccess(isProbe, probeToken);
                probeSettled = true;

                if (decision.Kind == QuotaDecisionKind.AllowedBorrowed && lane.EnforcementMode != EnforcementMode.Shadow)
                {
                    _telemetry.RecordBorrowedQuota(lane.Id);
                }

                return ApplyEnforcementMode(lane, decision);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested && !isProbe)
            {
                throw;
            }
            catch
            {
                _circuitBreaker.RecordFailure(isProbe, probeToken);
                probeSettled = true;
                return ApplyEnforcementMode(lane, EvaluateLocal(snapshot, lane, upstreamId, effectiveGlobalMax, clientId));
            }
            finally
            {
                if (isProbe && !probeSettled)
                {
                    _circuitBreaker.ReleaseHalfOpenProbe(probeToken);
                }
            }
        }

        return ApplyEnforcementMode(lane, EvaluateLocal(snapshot, lane, upstreamId, effectiveGlobalMax, clientId));
    }

    private QuotaDecision EvaluateLocal(
        GatewaySnapshot snapshot,
        LaneConfig lane,
        string upstreamId,
        int effectiveGlobalMax,
        string? clientId)
    {
        var replicaCount = _replicaDiscovery.GetActiveReplicaCount();
        var table = GetOrBuildLocalTable(snapshot, upstreamId, effectiveGlobalMax, replicaCount);

        if (!table.Limiters.TryGetValue(lane.Id, out var limiter))
        {
            return new QuotaDecision(false, QuotaDecisionKind.DeniedLocalLimit, 0, 1, "rate_limited_local", 1000);
        }

        // Fair-share sub-quota por cliente no fallback local com eviccao seletiva (sem Clear() global)
        if (lane.MaxTpsPerClient is > 0 && !string.IsNullOrEmpty(clientId))
        {
            var perReplicaClientCap = Math.Max(1, lane.MaxTpsPerClient.Value / Math.Max(1, replicaCount));
            var clientKey = $"{snapshot.ConfigVersion}:{upstreamId}:{lane.Id}:{clientId}";
            if (_clientLimiters.Count >= MaxLocalClientLimiters && !_clientLimiters.ContainsKey(clientKey))
            {
                EvictStaleClientLimiters(snapshot.ConfigVersion);
            }

            var entry = _clientLimiters.GetOrAdd(
                clientKey,
                _ => new ClientLimiterEntry(
                    new FastCircularWindowLimiter(perReplicaClientCap, LocalQuotaCalculator.StandardWindowMs),
                    snapshot.ConfigVersion));

            entry.Touch(Environment.TickCount64);
            if (entry.Limiter.Capacity != perReplicaClientCap)
            {
                entry = new ClientLimiterEntry(
                    new FastCircularWindowLimiter(perReplicaClientCap, LocalQuotaCalculator.StandardWindowMs),
                    snapshot.ConfigVersion);
                _clientLimiters[clientKey] = entry;
            }

            if (!entry.Limiter.TryAcquire())
            {
                return new QuotaDecision(
                    false,
                    QuotaDecisionKind.DeniedClientQuota,
                    0,
                    entry.Limiter.RetryAfterSeconds,
                    "rate_limited_client_quota",
                    entry.Limiter.GetRetryAfterMs());
            }
        }

        // Modo Shadow nao consome slots do InstanceLimiter global para nao causar starvation em lanes Enforce
        if (lane.EnforcementMode == EnforcementMode.Shadow)
        {
            if (limiter.TryAcquire())
            {
                return new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 1, 0, "upstream_passthru", 0);
            }

            return new QuotaDecision(
                false,
                QuotaDecisionKind.DeniedLocalLimit,
                0,
                limiter.RetryAfterSeconds,
                "rate_limited_local",
                limiter.GetRetryAfterMs());
        }

        if (!limiter.TryAcquireWithSlot(out var slotIdx, out var acquiredTs, out var previousTs))
        {
            return new QuotaDecision(
                false,
                QuotaDecisionKind.DeniedLocalLimit,
                0,
                limiter.RetryAfterSeconds,
                "rate_limited_local",
                limiter.GetRetryAfterMs());
        }

        if (!table.InstanceLimiter.TryAcquire())
        {
            // Reverte slot da lane para nao queimar cota local quando o teto global da instancia nega
            limiter.Rollback(slotIdx, acquiredTs, previousTs);
            return new QuotaDecision(
                false,
                QuotaDecisionKind.DeniedLocalLimit,
                0,
                table.InstanceLimiter.RetryAfterSeconds,
                "rate_limited_local",
                table.InstanceLimiter.GetRetryAfterMs());
        }

        return new QuotaDecision(true, QuotaDecisionKind.AllowedOwn, 1, 0, "upstream_passthru", 0);
    }

    private void EvictStaleClientLimiters(long currentVersion)
    {
        var now = Environment.TickCount64;

        foreach (var kv in _clientLimiters)
        {
            if (kv.Value.ConfigVersion != currentVersion || (now - kv.Value.LastAccessTick) >= 2000)
            {
                _clientLimiters.TryRemove(kv.Key, out _);
            }
        }

        // Se ainda estiver acima do teto, remove apenas as entradas mais antigas (nunca zera todas)
        if (_clientLimiters.Count >= MaxLocalClientLimiters)
        {
            var toDrop = (_clientLimiters.Count - MaxLocalClientLimiters) + Math.Max(1, MaxLocalClientLimiters / 8);
            var oldest = _clientLimiters
                .OrderBy(kv => kv.Value.LastAccessTick)
                .Take(toDrop)
                .Select(kv => kv.Key)
                .ToList();
            foreach (var key in oldest)
            {
                _clientLimiters.TryRemove(key, out _);
            }
        }
    }

    private static QuotaDecision ApplyEnforcementMode(LaneConfig lane, QuotaDecision decision)
    {
        if (!decision.IsAllowed &&
            lane.EnforcementMode == EnforcementMode.Shadow &&
            decision.Kind != QuotaDecisionKind.DeniedLaneDisabled)
        {
            return new QuotaDecision(
                IsAllowed: true,
                Kind: QuotaDecisionKind.ShadowWouldRateLimit,
                RemainingInWindow: decision.RemainingInWindow,
                RetryAfterSeconds: 0,
                DecisionHeaderValue: "would_rate_limit",
                RetryAfterMs: 0);
        }

        return decision;
    }

    private LocalLimiterTable GetOrBuildLocalTable(
        GatewaySnapshot snapshot,
        string upstreamId,
        int effectiveGlobalMax,
        int replicaCount)
    {
        if (_cachedLocalTables.TryGetValue(upstreamId, out var current) &&
            current.ConfigVersion == snapshot.ConfigVersion &&
            string.Equals(current.ConfigHash, snapshot.ConfigHash, StringComparison.Ordinal) &&
            current.EffectiveGlobalMax == effectiveGlobalMax &&
            current.ReplicaCount == replicaCount)
        {
            return current;
        }

        lock (_rebuildLock)
        {
            if (_cachedLocalTables.TryGetValue(upstreamId, out current) &&
                current.ConfigVersion == snapshot.ConfigVersion &&
                string.Equals(current.ConfigHash, snapshot.ConfigHash, StringComparison.Ordinal) &&
                current.EffectiveGlobalMax == effectiveGlobalMax &&
                current.ReplicaCount == replicaCount)
            {
                return current;
            }

            var instanceMaxTps = Math.Max(1, effectiveGlobalMax / Math.Max(1, replicaCount));
            var instanceLimiter = current?.InstanceLimiter is not null &&
                                  current.InstanceLimiter.Capacity == instanceMaxTps &&
                                  current.InstanceLimiter.WindowMs == LocalQuotaCalculator.StandardWindowMs
                ? current.InstanceLimiter
                : new FastCircularWindowLimiter(instanceMaxTps, LocalQuotaCalculator.StandardWindowMs);

            var scopeFilter = snapshot.Upstreams.Count > 0 ? upstreamId : null;
            var quotas = LocalQuotaCalculator.Calculate(snapshot, effectiveGlobalMax, replicaCount, upstreamId: scopeFilter);
            var limiters = new Dictionary<string, FastCircularWindowLimiter>(quotas.Count, StringComparer.OrdinalIgnoreCase);
            foreach (var (laneId, q) in quotas)
            {
                if (current?.Limiters is not null &&
                    current.Limiters.TryGetValue(laneId, out var existing) &&
                    existing.Capacity == q.Capacity &&
                    existing.WindowMs == q.WindowMs)
                {
                    limiters[laneId] = existing;
                }
                else
                {
                    limiters[laneId] = new FastCircularWindowLimiter(q.Capacity, q.WindowMs);
                }
            }

            var next = new LocalLimiterTable(snapshot.ConfigVersion, snapshot.ConfigHash, effectiveGlobalMax, replicaCount, instanceLimiter, limiters);
            _cachedLocalTables[upstreamId] = next;

            // Remove tabelas de upstreams que nao existem mais na nova configuracao
            if (snapshot.Upstreams.Count > 0)
            {
                foreach (var key in _cachedLocalTables.Keys)
                {
                    if (!snapshot.UpstreamsById.ContainsKey(key))
                    {
                        _cachedLocalTables.TryRemove(key, out _);
                    }
                }
            }

            return next;
        }
    }

    private static string NormalizeUpstreamId(string? upstreamId) =>
        string.IsNullOrWhiteSpace(upstreamId) ? UpstreamConfig.DefaultUpstreamId : upstreamId.Trim().ToLowerInvariant();

    private sealed class ClientLimiterEntry
    {
        public FastCircularWindowLimiter Limiter { get; }
        public long ConfigVersion { get; }
        private long _lastAccessTick;

        public ClientLimiterEntry(FastCircularWindowLimiter limiter, long configVersion)
        {
            Limiter = limiter;
            ConfigVersion = configVersion;
            _lastAccessTick = Environment.TickCount64;
        }

        public long LastAccessTick => Volatile.Read(ref _lastAccessTick);
        public void Touch(long tick) => Volatile.Write(ref _lastAccessTick, tick);
    }

    private sealed record LocalLimiterTable(
        long ConfigVersion,
        string ConfigHash,
        int EffectiveGlobalMax,
        int ReplicaCount,
        FastCircularWindowLimiter InstanceLimiter,
        IReadOnlyDictionary<string, FastCircularWindowLimiter> Limiters);
}
