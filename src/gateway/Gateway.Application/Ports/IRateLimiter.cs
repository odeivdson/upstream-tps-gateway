using Gateway.Domain.Models;

namespace Gateway.Application.Ports;

/// <summary>
/// Port de admissao de TPS (coordenador Redis Lua + fallback local lock-free).
/// </summary>
public interface IRateLimiter
{
    ValueTask<QuotaDecision> TryAcquireAsync(
        GatewaySnapshot snapshot,
        LaneConfig lane,
        CancellationToken cancellationToken,
        string? clientId = null);
}
