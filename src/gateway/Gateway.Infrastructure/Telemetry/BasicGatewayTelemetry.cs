using Gateway.Application.Ports;

namespace Gateway.Infrastructure.Telemetry;

/// <summary>
/// Implementacao base de telemetria e descoberta de replicas (enriquecida com OpenTelemetry e Redis no Marco 5).
/// </summary>
public sealed class BasicGatewayTelemetry : IGatewayTelemetry
{
    public void RecordRequest(string laneId, int statusCode, string decisionSource, double durationMs) { }
    public void RecordBorrowedQuota(string laneId) { }
    public void RecordAuthFailure(string reason) { }
    public void RecordSnapshotReloadFailure(string reason) { }
    public void RecordUpstreamDuration(string laneId, int statusCode, double durationMs) { }
    public void RecordUpstreamRateLimitRemaining(string laneId, int remaining) { }
}

public sealed class StaticFallbackReplicaDiscovery : IReplicaDiscovery
{
    private readonly int _fallbackCount;

    public StaticFallbackReplicaDiscovery(int fallbackCount = 1)
    {
        _fallbackCount = Math.Max(1, fallbackCount);
    }

    public int GetActiveReplicaCount() => _fallbackCount;
}
