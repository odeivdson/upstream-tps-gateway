using System.Diagnostics;
using System.Diagnostics.Metrics;
using Gateway.Application.Ports;
using Gateway.Infrastructure.Resilience;

namespace Gateway.Infrastructure.Telemetry;

/// <summary>
/// Telemetria zero-alloc via System.Diagnostics.Metrics utilizando TagList na stack.
/// </summary>
public sealed class GatewayTelemetry : IGatewayTelemetry, IDisposable
{
    public const string MeterName = "UpstreamTpsGateway";

    private readonly Meter _meter;
    private readonly Counter<long> _requestsTotal;
    private readonly Counter<long> _quotaBorrowedTotal;
    private readonly Counter<long> _authFailuresTotal;
    private readonly Counter<long> _snapshotReloadFailures;
    private readonly Histogram<int> _upstreamRateLimitRemaining;
    private readonly Histogram<double> _requestDurationMs;
    private readonly Histogram<double> _upstreamDurationMs;

    public GatewayTelemetry(
        LockFreeCircuitBreaker circuitBreaker,
        IAimdController aimd)
    {
        _meter = new Meter(MeterName, "1.0.0");

        _requestsTotal = _meter.CreateCounter<long>("gw.requests.total");
        _quotaBorrowedTotal = _meter.CreateCounter<long>("gw.quota.borrowed.total");
        _authFailuresTotal = _meter.CreateCounter<long>("gw.auth.failures.total");
        _snapshotReloadFailures = _meter.CreateCounter<long>("gw.snapshot.reload.failures");
        _upstreamRateLimitRemaining = _meter.CreateHistogram<int>("gw.upstream.ratelimit.remaining");
        _requestDurationMs = _meter.CreateHistogram<double>("gw.request.duration.ms");
        _upstreamDurationMs = _meter.CreateHistogram<double>("gw.upstream.duration.ms");

        _meter.CreateObservableGauge("gw.redis.cb.state", () => (int)circuitBreaker.CurrentState);
        _meter.CreateObservableGauge("gw.aimd.effective_max_tps", () => aimd.CurrentEffectiveMaxTps);
    }

    public void RecordRequest(string laneId, int statusCode, string decisionSource, double durationMs)
    {
        var tags = new TagList
        {
            { "lane", laneId },
            { "status", statusCode },
            { "decision_source", decisionSource }
        };
        _requestsTotal.Add(1, tags);
        _requestDurationMs.Record(durationMs, tags);
    }

    public void RecordBorrowedQuota(string laneId)
    {
        var tags = new TagList { { "lane", laneId } };
        _quotaBorrowedTotal.Add(1, tags);
    }

    public void RecordAuthFailure(string reason)
    {
        var tags = new TagList { { "reason", reason } };
        _authFailuresTotal.Add(1, tags);
    }

    public void RecordSnapshotReloadFailure(string reason)
    {
        var tags = new TagList { { "reason", reason } };
        _snapshotReloadFailures.Add(1, tags);
    }

    public void RecordUpstreamDuration(string laneId, int statusCode, double durationMs)
    {
        var tags = new TagList
        {
            { "lane", laneId },
            { "status", statusCode }
        };
        _upstreamDurationMs.Record(durationMs, tags);
    }

    public void RecordUpstreamRateLimitRemaining(string laneId, int remaining)
    {
        var tags = new TagList { { "lane", laneId } };
        _upstreamRateLimitRemaining.Record(remaining, tags);
    }

    public void Dispose() => _meter.Dispose();
}
