namespace Gateway.Application.Ports;

/// <summary>
/// Port de controle adaptativo (AIMD) que reduz temporariamente o teto efetivo
/// quando o fornecedor retorna HTTP 429 inesperado e recupera gradualmente apos estabilidade.
/// </summary>
public interface IAimdController
{
    int GetEffectiveGlobalMaxTps(int configuredGlobalMaxTps, int safetyMarginTps);
    void RecordUpstreamStatus(int statusCode);
    int CurrentReductionTps { get; }
    int CurrentEffectiveMaxTps { get; }

    int GetEffectiveGlobalMaxTps(string upstreamId, int configuredGlobalMaxTps, int safetyMarginTps) =>
        GetEffectiveGlobalMaxTps(configuredGlobalMaxTps, safetyMarginTps);
    void RecordUpstreamStatus(string upstreamId, int statusCode) =>
        RecordUpstreamStatus(statusCode);
    int GetReductionTps(string upstreamId) => CurrentReductionTps;
}

/// <summary>
/// Port de descoberta dinamica do numero de replicas ativas do gateway.
/// </summary>
public interface IReplicaDiscovery
{
    int GetActiveReplicaCount();
}
