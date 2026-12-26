using Gateway.Domain.Models;

namespace Gateway.Application.Ports;

/// <summary>
/// Port para injecao de credenciais de saida (API Key, mTLS, OAuth2) no fornecedor externo.
/// No simulador utiliza NoOpUpstreamAuthProvider.
/// </summary>
public interface IUpstreamAuthProvider
{
    void ApplyOutboundAuth(HttpRequestMessage upstreamRequest, LaneConfig lane);
    ValueTask ApplyOutboundAuthAsync(
        HttpRequestMessage upstreamRequest,
        LaneConfig lane,
        UpstreamConfig? upstream,
        CancellationToken cancellationToken = default)
    {
        ApplyOutboundAuth(upstreamRequest, lane);
        return ValueTask.CompletedTask;
    }
}
