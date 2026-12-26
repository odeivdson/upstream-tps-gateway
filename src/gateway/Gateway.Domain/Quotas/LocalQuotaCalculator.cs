using Gateway.Domain.Models;

namespace Gateway.Domain.Quotas;

/// <summary>
/// Cota local calculada para uma lane no fallback circular quando o Redis esta indisponivel.
/// Quando <see cref="IsFractional"/> e verdadeiro, a lane recebe 1 slot a cada <see cref="WindowMs"/>
/// (ex.: 5.000 ms) para evitar starvation absoluto quando ha mais lanes que instanceMaxTps.
/// </summary>
public sealed record LocalLaneQuota(
    string LaneId,
    int Capacity,
    int WindowMs,
    bool IsFractional);

/// <summary>
/// Calcula as cotas locais de fallback por instancia respeitando:
/// 1. instanceMaxTps = Math.Max(1, effectiveGlobalMaxTps / replicaCount)
/// 2. Reserva baixa e limitada para a lane "default"
/// 3. Piso de 1 TPS para lanes categorizadas em ordem de prioridade (P1..Pn)
/// 4. Rateio proporcional do saldo restante por (baseTps * priorityMultiplier)
/// 5. Janela fracionada (1 req / overflowWindowMs) para lanes excedentes sem starvation
/// </summary>
public static class LocalQuotaCalculator
{
    public const int StandardWindowMs = 1000;
    public const int DefaultOverflowWindowMs = 5000;

    public static IReadOnlyDictionary<string, LocalLaneQuota> Calculate(
        GatewaySnapshot snapshot,
        int effectiveGlobalMaxTps,
        int replicaCount,
        int overflowWindowMs = DefaultOverflowWindowMs,
        string? upstreamId = null)
    {
        var safeReplicas = Math.Max(1, replicaCount);
        var safeGlobal = Math.Max(1, effectiveGlobalMaxTps);
        var instanceMaxTps = Math.Max(1, safeGlobal / safeReplicas);
        var safeOverflowMs = Math.Max(StandardWindowMs, overflowWindowMs);

        var scopedLanes = string.IsNullOrWhiteSpace(upstreamId)
            ? snapshot.Lanes
            : snapshot.Lanes
                .Where(l => string.Equals(
                    string.IsNullOrWhiteSpace(l.UpstreamId) ? UpstreamConfig.DefaultUpstreamId : l.UpstreamId,
                    upstreamId,
                    StringComparison.OrdinalIgnoreCase))
                .ToList();

        var result = new Dictionary<string, LocalLaneQuota>(
            scopedLanes.Count,
            StringComparer.OrdinalIgnoreCase);

        var allocations = new Dictionary<string, int>(
            scopedLanes.Count,
            StringComparer.OrdinalIgnoreCase);

        var categorized = scopedLanes
            .Where(l => !string.Equals(l.Id, LaneConfig.DefaultLaneId, StringComparison.OrdinalIgnoreCase) && l.Enabled)
            .OrderBy(l => l.Priority)
            .ThenByDescending(l => l.BaseTps)
            .ToList();

        var scopedDefaultLane = scopedLanes.FirstOrDefault(l =>
            string.Equals(l.Id, LaneConfig.DefaultLaneId, StringComparison.OrdinalIgnoreCase));

        foreach (var lane in scopedLanes)
        {
            if (!lane.Enabled)
            {
                result[lane.Id] = new LocalLaneQuota(lane.Id, 0, StandardWindowMs, false);
            }
            else
            {
                allocations[lane.Id] = 0;
            }
        }

        var remaining = instanceMaxTps;

        // 1. Reserva baixa para a lane default apenas se pertencer ao escopo e houver folga (> 1 TPS)
        if (scopedDefaultLane is { Enabled: true })
        {
            if (instanceMaxTps >= 2 && scopedDefaultLane.BaseTps > 0)
            {
                allocations[scopedDefaultLane.Id] = 1;
                remaining -= 1;
            }
        }

        // 2. Piso de 1 TPS para lanes categorizadas por ordem de prioridade (P1 -> Pn)
        foreach (var lane in categorized)
        {
            if (remaining <= 0)
                break;

            allocations[lane.Id] = 1;
            remaining -= 1;
        }

        // 3. Rateio proporcional do saldo restante por peso (baseTps * priorityMultiplier)
        if (remaining > 0 && categorized.Count > 0)
        {
            var maxPriority = categorized.Max(l => l.Priority);
            var weights = new double[categorized.Count];
            double totalWeight = 0;

            for (var i = 0; i < categorized.Count; i++)
            {
                var lane = categorized[i];
                var priorityMultiplier = (maxPriority - lane.Priority) + 1;
                var weight = Math.Max(1, lane.BaseTps) * (double)priorityMultiplier;
                weights[i] = weight;
                totalWeight += weight;
            }

            if (totalWeight > 0)
            {
                var poolToDistribute = remaining;
                for (var i = 0; i < categorized.Count; i++)
                {
                    var extra = (int)Math.Floor(poolToDistribute * (weights[i] / totalWeight));
                    if (extra > 0)
                    {
                        allocations[categorized[i].Id] += extra;
                        remaining -= extra;
                    }
                }

                // Distribui sobra residual (residuo de arredondamento) por ordem de prioridade
                var idx = 0;
                while (remaining > 0 && idx < categorized.Count)
                {
                    allocations[categorized[idx].Id] += 1;
                    remaining -= 1;
                    idx++;
                }
            }
        }

        // 4. Converte para LocalLaneQuota aplicando janela fracionada para quem ficou com 0 TPS
        foreach (var (laneId, quota) in allocations)
        {
            if (quota > 0)
            {
                result[laneId] = new LocalLaneQuota(laneId, quota, StandardWindowMs, IsFractional: false);
            }
            else
            {
                result[laneId] = new LocalLaneQuota(laneId, 1, safeOverflowMs, IsFractional: true);
            }
        }

        return result;
    }
}
