using Gateway.Application.Ports;
using Gateway.Domain.Models;

namespace Gateway.Infrastructure.Auth;

/// <summary>
/// Implementacao padrao (No-Op) para o simulador de fornecedor.
/// Em producao, pode ser substituida por API Key, mTLS ou OAuth2 Client Credentials.
/// </summary>
public sealed class NoOpUpstreamAuthProvider : IUpstreamAuthProvider
{
    public void ApplyOutboundAuth(HttpRequestMessage upstreamRequest, LaneConfig lane)
    {
        // Nenhuma credencial outbound necessaria para o simulador local.
    }
}
