using Gateway.Application.Ports;
using Gateway.Domain.Models;
using Gateway.Domain.Quotas;
using Gateway.Infrastructure.Resilience;

namespace Gateway.Infrastructure.RateLimiting;

/// <summary>
/// Coordenador resiliente de TPS que integra:
/// - Redis Lua atomico quando o circuito esta Closed
/// - LockFreeCircuitBreaker com cooldown anti-split-brain
/// - FastCircularWindowLimiter pre-alocado por lane quando o Redis esta Open ou em cooldown
/// - AIMD para ajuste dinamico em 429 do fornecedor
/// - Modo Shadow (dry-run) marcando would_rate_limit sem bloquear
/// </summary>
public sealed class ResilientRateLimiter : IRateLimiter
{
    private readonly RedisLuaRateLimiter _redisLimiter;
    private readonly LockFreeCircuitBreaker _circuitBreaker;
    private readonly IAimdController _aimd;
    private readonly IReplicaDiscovery _replicaDiscovery;
    private readonly IGatewayTelemetry _telemetry;

    private readonly object _rebuildLock = new();
    private LocalLimiterTable? _cachedLocalTable;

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
        CancellationToken cancellationToken)
    {
        // Kill-switch imediato independente de Redis ou fallback
        if (!lane.Enabled)
        {
            return new QuotaDecision(false, QuotaDecisionKind.DeniedLaneDisabled, 0, 1, "lane_disabled");
        }

        var effectiveGlobalMax = _aimd.GetEffectiveGlobalMaxTps(snapshot.GlobalMaxTps, snapshot.SafetyMarginTps);

        // Durante cooldown anti-split-brain logo apos HalfOpen -> Closed, usa limitador local
        // para impedir soma do saldo residual local com a janela zerada do Redis.
        if (_circuitBreaker.IsInCooldown)
        {
            return ApplyEnforcementMode(lane, EvaluateLocal(snapshot, lane, effectiveGlobalMax));
        }

        if (_circuitBreaker.TryEnter(out var isProbe))
        {
            var probeSettled = false;
            try
            {
                // Sondagem HalfOpen usa CancellationToken.None para impedir que cancelamento do cliente
                // aborte a probe antes da resposta do Redis (protegida pelo timeout curto do StackExchange.Redis).
                var evalCt = isProbe ? CancellationToken.None : cancellationToken;
                var decision = await _redisLimiter.TryAcquireAsync(lane, effectiveGlobalMax, evalCt);
                _circuitBreaker.RecordSuccess(isProbe);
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
                _circuitBreaker.RecordFailure(isProbe);
                probeSettled = true;
                // Fallback imediato para o limitador circular local sem alocar
                return ApplyEnforcementMode(lane, EvaluateLocal(snapshot, lane, effectiveGlobalMax));
            }
            finally
            {
                if (isProbe && !probeSettled)
                {
                    _circuitBreaker.ReleaseHalfOpenProbe();
                }
            }
        }

        // Circuito Open (ou outro thread ja esta sondando HalfOpen): usa limitador circular local
        return ApplyEnforcementMode(lane, EvaluateLocal(snapshot, lane, effectiveGlobalMax));
    }

    private QuotaDecision EvaluateLocal(GatewaySnapshot snapshot, LaneConfig lane, int effectiveGlobalMax)
    {
        var replicaCount = _replicaDiscovery.GetActiveReplicaCount();
        var table = GetOrBuildLocalTable(snapshot, effectiveGlobalMax, replicaCount);

        if (!table.Limiters.TryGetValue(lane.Id, out var limiter))
        {
            return new QuotaDecision(false, QuotaDecisionKind.DeniedLocalLimit, 0, 1, "rate_limited_local", 1000);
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

        // Ordem correta: valida primeiro o limiter da lane para impedir que requisicoes rejeitadas
        // de uma lane de baixa prioridade (ex.: default) queimem slots do InstanceLimiter global e
        // causem starvation em lanes criticas (ex.: payments P1).
        if (!limiter.TryAcquire())
        {
            return new QuotaDecision(
                false,
                QuotaDecisionKind.DeniedLocalLimit,
                0,
                limiter.RetryAfterSeconds,
                "rate_limited_local",
                limiter.GetRetryAfterMs());
        }

        // Teto global da instancia impede que lanes fracionadas somadas ultrapassem instanceMaxTps
        if (!table.InstanceLimiter.TryAcquire())
        {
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
        int effectiveGlobalMax,
        int replicaCount)
    {
        var current = Volatile.Read(ref _cachedLocalTable);
        if (current is not null &&
            current.ConfigVersion == snapshot.ConfigVersion &&
            string.Equals(current.ConfigHash, snapshot.ConfigHash, StringComparison.Ordinal) &&
            current.EffectiveGlobalMax == effectiveGlobalMax &&
            current.ReplicaCount == replicaCount)
        {
            return current;
        }

        lock (_rebuildLock)
        {
            current = Volatile.Read(ref _cachedLocalTable);
            if (current is not null &&
                current.ConfigVersion == snapshot.ConfigVersion &&
                string.Equals(current.ConfigHash, snapshot.ConfigHash, StringComparison.Ordinal) &&
                current.EffectiveGlobalMax == effectiveGlobalMax &&
                current.ReplicaCount == replicaCount)
            {
                return current;
            }

            var instanceMaxTps = Math.Max(1, effectiveGlobalMax / Math.Max(1, replicaCount));
            // Reaproveita o limiter existente caso a capacidade/janela nao tenha mudado
            // para nao zerar timestamps da janela ativa de 1 segundo durante ajustes de AIMD/config.
            var instanceLimiter = current?.InstanceLimiter is not null &&
                                  current.InstanceLimiter.Capacity == instanceMaxTps &&
                                  current.InstanceLimiter.WindowMs == LocalQuotaCalculator.StandardWindowMs
                ? current.InstanceLimiter
                : new FastCircularWindowLimiter(instanceMaxTps, LocalQuotaCalculator.StandardWindowMs);

            var quotas = LocalQuotaCalculator.Calculate(snapshot, effectiveGlobalMax, replicaCount);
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
            Volatile.Write(ref _cachedLocalTable, next);
            return next;
        }
    }

    private sealed record LocalLimiterTable(
        long ConfigVersion,
        string ConfigHash,
        int EffectiveGlobalMax,
        int ReplicaCount,
        FastCircularWindowLimiter InstanceLimiter,
        IReadOnlyDictionary<string, FastCircularWindowLimiter> Limiters);
}
