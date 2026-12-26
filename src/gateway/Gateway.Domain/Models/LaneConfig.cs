namespace Gateway.Domain.Models;

/// <summary>
/// Regra de roteamento associada a uma lane.
/// </summary>
public sealed record RouteRule(
    string Method,
    string PathPrefix,
    string LaneId);

/// <summary>
/// Configuracao imutavel de uma lane (servico) no snapshot ativo.
/// </summary>
public sealed record LaneConfig(
    string Id,
    int BaseTps,
    int Priority,
    bool Enabled,
    EnforcementMode EnforcementMode,
    IReadOnlySet<string> AllowedClientIds,
    IReadOnlyList<RouteRule> Routes,
    string UpstreamId = UpstreamConfig.DefaultUpstreamId,
    int? MaxTpsPerClient = null)
{
    public const string DefaultLaneId = "default";

    /// <summary>
    /// Verifica se o client_id (azp) possui permissao para esta lane.
    /// Se AllowedClientIds estiver vazio, qualquer cliente autenticado e autorizado.
    /// </summary>
    public bool IsClientAuthorized(string? clientId)
    {
        if (AllowedClientIds.Count == 0)
            return true;

        return !string.IsNullOrEmpty(clientId) && AllowedClientIds.Contains(clientId);
    }
}
