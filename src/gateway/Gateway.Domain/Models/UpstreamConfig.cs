namespace Gateway.Domain.Models;

/// <summary>
/// Configuracao imutavel de um fornecedor upstream (topologia multi-fornecedor).
/// </summary>
public sealed record UpstreamConfig(
    string Id,
    string BaseUrl,
    int GlobalMaxTps,
    int SafetyMarginTps,
    string AuthProfile = "default",
    int MaxConnectionsHighPriority = 50,
    int MaxConnectionsNormalPriority = 150)
{
    public const string DefaultUpstreamId = "default";
}
