using System.Collections.Concurrent;
using Gateway.Application.Ports;
using Gateway.Domain.Models;
using Microsoft.Extensions.Logging;

namespace Gateway.Infrastructure.Resilience;

/// <summary>
/// Registro de circuit breakers lock-free por upstream para isolar falhas 5xx de um fornecedor
/// sem impactar outros fornecedores ou lanes saudaveis.
/// </summary>
public sealed class UpstreamCircuitBreakerRegistry
{
    private readonly int _failureThreshold;
    private readonly long _openDurationMs;
    private readonly long _cooldownMs;
    private readonly long _probeLeaseMs;
    private readonly IGatewayTelemetry? _telemetry;
    private readonly ILogger? _logger;
    private readonly ConcurrentDictionary<string, LockFreeCircuitBreaker> _breakers = new(StringComparer.OrdinalIgnoreCase);

    public UpstreamCircuitBreakerRegistry(
        int failureThreshold = 5,
        long openDurationMs = 10_000,
        long cooldownMs = 1_000,
        long probeLeaseMs = 5_000,
        IGatewayTelemetry? telemetry = null,
        ILogger? logger = null)
    {
        _failureThreshold = Math.Max(1, failureThreshold);
        _openDurationMs = Math.Max(100, openDurationMs);
        _cooldownMs = Math.Max(0, cooldownMs);
        _probeLeaseMs = Math.Max(100, probeLeaseMs);
        _telemetry = telemetry;
        _logger = logger;
    }

    public LockFreeCircuitBreaker GetOrCreate(string upstreamId)
    {
        var key = string.IsNullOrWhiteSpace(upstreamId) ? UpstreamConfig.DefaultUpstreamId : upstreamId;
        return _breakers.GetOrAdd(key, id => new LockFreeCircuitBreaker(
            _failureThreshold,
            _openDurationMs,
            _cooldownMs,
            probeLeaseMs: _probeLeaseMs,
            logger: _logger,
            name: $"upstream:{id}"));
    }

    public bool TryEnter(string upstreamId, out bool isHalfOpenProbe)
    {
        var cb = GetOrCreate(upstreamId);
        var entered = cb.TryEnter(out isHalfOpenProbe);
        _telemetry?.RecordUpstreamCircuitState(upstreamId, (int)cb.CurrentState);
        return entered;
    }

    public void RecordStatus(string upstreamId, int statusCode, bool wasHalfOpenProbe)
    {
        var cb = GetOrCreate(upstreamId);
        if (statusCode >= 500)
        {
            cb.RecordFailure(wasHalfOpenProbe);
        }
        else
        {
            cb.RecordSuccess(wasHalfOpenProbe);
        }
        _telemetry?.RecordUpstreamCircuitState(upstreamId, (int)cb.CurrentState);
    }

    public void RecordTransportFailure(string upstreamId, bool wasHalfOpenProbe)
    {
        var cb = GetOrCreate(upstreamId);
        cb.RecordFailure(wasHalfOpenProbe);
        _telemetry?.RecordUpstreamCircuitState(upstreamId, (int)cb.CurrentState);
    }

    public void ReleaseProbe(string upstreamId)
    {
        var cb = GetOrCreate(upstreamId);
        cb.ReleaseHalfOpenProbe();
        _telemetry?.RecordUpstreamCircuitState(upstreamId, (int)cb.CurrentState);
    }

    public IReadOnlyDictionary<string, string> GetStates() =>
        _breakers.ToDictionary(kv => kv.Key, kv => kv.Value.CurrentState.ToString(), StringComparer.OrdinalIgnoreCase);
}
