namespace Gateway.Application.Ports;

/// <summary>
/// Port de telemetria zero-alloc (System.Diagnostics.Metrics com TagList na stack).
/// </summary>
public interface IGatewayTelemetry
{
    void RecordRequest(string laneId, int statusCode, string decisionSource, double durationMs);
    void RecordBorrowedQuota(string laneId);
    void RecordAuthFailure(string reason);
    void RecordSnapshotReloadFailure(string reason);
    void RecordUpstreamDuration(string laneId, int statusCode, double durationMs);
    void RecordUpstreamRateLimitRemaining(string laneId, int remaining);
    void RecordRedisEvalDuration(string upstreamId, double durationMs, bool succeeded) { }
    void RecordQueueWait(string laneId, double waitMs, bool queueFull) { }
    void RecordUpstreamCircuitState(string upstreamId, int state) { }
}
