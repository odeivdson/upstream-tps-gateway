using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Gateway.Application.Ports;
using Gateway.Infrastructure.Resilience;

namespace Gateway.Infrastructure.Telemetry;

/// <summary>
/// Telemetria zero-alloc via System.Diagnostics.Metrics utilizando TagList na stack
/// e ActivitySource para tracing distribuido W3C/OTLP.
/// </summary>
public sealed class GatewayTelemetry : IGatewayTelemetry, IDisposable
{
    public const string MeterName = "UpstreamTpsGateway";
    public const string ActivitySourceName = "UpstreamTpsGateway";

    public static readonly ActivitySource ActivitySource = new(ActivitySourceName, "1.0.0");

    private readonly Meter _meter;
    private readonly Counter<long> _requestsTotal;
    private readonly Counter<long> _quotaBorrowedTotal;
    private readonly Counter<long> _authFailuresTotal;
    private readonly Counter<long> _snapshotReloadFailures;
    private readonly Counter<long> _redisEvalErrorsTotal;
    private readonly Counter<long> _queueRejectedTotal;
    private readonly Histogram<int> _upstreamRateLimitRemaining;
    private readonly Histogram<double> _requestDurationMs;
    private readonly Histogram<double> _upstreamDurationMs;
    private readonly Histogram<double> _redisEvalDurationMs;
    private readonly Histogram<double> _queueWaitMs;
    private readonly ConcurrentDictionary<string, int> _upstreamCbStates = new(StringComparer.OrdinalIgnoreCase);
    private Func<int>? _queueDepthProvider;

    public GatewayTelemetry(
        LockFreeCircuitBreaker circuitBreaker,
        IAimdController aimd,
        PriorityWaitQueue? priorityQueue = null)
    {
        _meter = new Meter(MeterName, "1.0.0");
        if (priorityQueue is not null)
        {
            _queueDepthProvider = () => priorityQueue.CurrentDepth;
        }

        _requestsTotal = _meter.CreateCounter<long>("gw.requests.total");
        _quotaBorrowedTotal = _meter.CreateCounter<long>("gw.quota.borrowed.total");
        _authFailuresTotal = _meter.CreateCounter<long>("gw.auth.failures.total");
        _snapshotReloadFailures = _meter.CreateCounter<long>("gw.snapshot.reload.failures");
        _redisEvalErrorsTotal = _meter.CreateCounter<long>("gw.redis.eval.errors.total");
        _queueRejectedTotal = _meter.CreateCounter<long>("gw.queue.rejected.total");
        _upstreamRateLimitRemaining = _meter.CreateHistogram<int>("gw.upstream.ratelimit.remaining");
        _requestDurationMs = _meter.CreateHistogram<double>("gw.request.duration.ms");
        _upstreamDurationMs = _meter.CreateHistogram<double>("gw.upstream.duration.ms");
        _redisEvalDurationMs = _meter.CreateHistogram<double>("gw.redis.eval.duration.ms");
        _queueWaitMs = _meter.CreateHistogram<double>("gw.queue.wait.ms");

        _meter.CreateObservableGauge("gw.redis.cb.state", () => (int)circuitBreaker.CurrentState);
        _meter.CreateObservableGauge("gw.aimd.effective_max_tps", () => ObserveAimdEffectiveMaxTps(aimd));
        _meter.CreateObservableGauge("gw.queue.depth", () => Volatile.Read(ref _queueDepthProvider)?.Invoke() ?? 0);
        _meter.CreateObservableGauge("gw.upstream.cb.state", ObserveUpstreamCircuitStates);
    }

    private static IEnumerable<Measurement<int>> ObserveAimdEffectiveMaxTps(IAimdController aimd)
    {
        if (aimd is AimdCeilingController local)
        {
            foreach (var kv in local.GetEffectiveMaxSnapshot())
            {
                yield return new Measurement<int>(kv.Value, new KeyValuePair<string, object?>("upstream", kv.Key));
            }
            yield break;
        }

        if (aimd is RedisClusterAimdController cluster)
        {
            foreach (var kv in cluster.GetEffectiveMaxSnapshot())
            {
                yield return new Measurement<int>(kv.Value, new KeyValuePair<string, object?>("upstream", kv.Key));
            }
            yield break;
        }

        yield return new Measurement<int>(aimd.CurrentEffectiveMaxTps, new KeyValuePair<string, object?>("upstream", "default"));
    }

    public void AttachPriorityQueue(PriorityWaitQueue priorityQueue) =>
        Volatile.Write(ref _queueDepthProvider, () => priorityQueue.CurrentDepth);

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

    public void RecordRedisEvalDuration(string upstreamId, double durationMs, bool succeeded)
    {
        var tags = new TagList
        {
            { "upstream", upstreamId },
            { "ok", succeeded }
        };
        _redisEvalDurationMs.Record(durationMs, tags);
        if (!succeeded)
        {
            _redisEvalErrorsTotal.Add(1, new TagList { { "upstream", upstreamId } });
        }
    }

    public void RecordQueueWait(string laneId, double waitMs, bool queueFull)
    {
        var tags = new TagList { { "lane", laneId } };
        _queueWaitMs.Record(waitMs, tags);
        if (queueFull)
        {
            _queueRejectedTotal.Add(1, tags);
        }
    }

    public void RecordUpstreamCircuitState(string upstreamId, int state)
    {
        _upstreamCbStates[upstreamId] = state;
    }

    private IEnumerable<Measurement<int>> ObserveUpstreamCircuitStates()
    {
        foreach (var kv in _upstreamCbStates)
        {
            yield return new Measurement<int>(kv.Value, new KeyValuePair<string, object?>("upstream", kv.Key));
        }
    }

    public void Dispose() => _meter.Dispose();
}
