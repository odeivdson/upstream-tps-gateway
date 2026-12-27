using Microsoft.Extensions.Logging;

namespace Gateway.Infrastructure.Resilience;

public enum CircuitState
{
    Closed = 0,
    Open = 1,
    HalfOpen = 2
}

/// <summary>
/// Circuit breaker lock-free implementado exclusivamente com Volatile/Interlocked e Environment.TickCount64.
/// - Closed (0) -> Open (1) apos N falhas consecutivas ou timeout curto.
/// - Open (1) -> HalfOpen (2) apos openDurationMs, permitindo apenas 1 requisicao de sondagem (CompareExchange).
/// - HalfOpen (2) -> Closed (0) ativa janela de cooldown anti-split-brain (cooldownMs).
/// Emite logs estruturados em todas as transicoes de estado.
/// </summary>
public sealed class LockFreeCircuitBreaker
{
    private readonly int _failureThreshold;
    private readonly long _openDurationMs;
    private readonly long _cooldownMs;
    private readonly long _probeLeaseMs;
    private readonly Func<long> _tickProvider;
    private readonly ILogger? _logger;
    private readonly string _name;

    private int _state = (int)CircuitState.Closed;
    private int _consecutiveFailures;
    private long _openedUntilTick;
    private int _halfOpenProbeInFlight;
    private long _probeStartedTick;
    private long _probeToken;
    private long _cooldownUntilTick;

    public LockFreeCircuitBreaker(
        int failureThreshold = 3,
        long openDurationMs = 5000,
        long cooldownMs = 1000,
        Func<long>? tickProvider = null,
        long probeLeaseMs = 5000,
        ILogger? logger = null,
        string name = "redis")
    {
        _failureThreshold = Math.Max(1, failureThreshold);
        _openDurationMs = Math.Max(100, openDurationMs);
        _cooldownMs = Math.Max(0, cooldownMs);
        _probeLeaseMs = Math.Max(100, probeLeaseMs);
        _tickProvider = tickProvider ?? (() => Environment.TickCount64);
        _logger = logger;
        _name = name;
    }

    public string Name => _name;
    public CircuitState CurrentState => (CircuitState)Volatile.Read(ref _state);
    public bool IsInCooldown => _tickProvider() < Volatile.Read(ref _cooldownUntilTick);

    public bool TryEnter(out bool isHalfOpenProbe) =>
        TryEnter(out isHalfOpenProbe, out _);

    public bool TryEnter(out bool isHalfOpenProbe, out long probeToken)
    {
        probeToken = 0;
        var state = (CircuitState)Volatile.Read(ref _state);

        if (state == CircuitState.Closed)
        {
            isHalfOpenProbe = false;
            return true;
        }

        var now = _tickProvider();

        if (state == CircuitState.Open)
        {
            if (now < Volatile.Read(ref _openedUntilTick))
            {
                isHalfOpenProbe = false;
                return false;
            }

            if (Interlocked.CompareExchange(ref _state, (int)CircuitState.HalfOpen, (int)CircuitState.Open) == (int)CircuitState.Open)
            {
                if (_tickProvider() < Volatile.Read(ref _openedUntilTick))
                {
                    Volatile.Write(ref _state, (int)CircuitState.Open);
                    isHalfOpenProbe = false;
                    return false;
                }

                _logger?.LogInformation("CircuitBreaker '{Name}' transitioned Open -> HalfOpen.", _name);
            }
        }

        if (Interlocked.CompareExchange(ref _halfOpenProbeInFlight, 1, 0) == 0)
        {
            if ((CircuitState)Volatile.Read(ref _state) != CircuitState.HalfOpen)
            {
                Volatile.Write(ref _halfOpenProbeInFlight, 0);
                isHalfOpenProbe = false;
                return false;
            }

            Volatile.Write(ref _probeStartedTick, now);
            probeToken = Interlocked.Increment(ref _probeToken);
            isHalfOpenProbe = true;
            return true;
        }

        var started = Volatile.Read(ref _probeStartedTick);
        if (started > 0 && (now - started) >= _probeLeaseMs &&
            (CircuitState)Volatile.Read(ref _state) == CircuitState.HalfOpen &&
            Interlocked.CompareExchange(ref _probeStartedTick, now, started) == started)
        {
            probeToken = Interlocked.Increment(ref _probeToken);
            _logger?.LogWarning("CircuitBreaker '{Name}' reclaimed orphaned HalfOpen probe after {LeaseMs}ms (token={Token}).", _name, _probeLeaseMs, probeToken);
            isHalfOpenProbe = true;
            return true;
        }

        isHalfOpenProbe = false;
        return false;
    }

    public void RecordSuccess(bool wasHalfOpenProbe) =>
        RecordSuccess(wasHalfOpenProbe, Volatile.Read(ref _probeToken));

    public void RecordSuccess(bool wasHalfOpenProbe, long probeToken)
    {
        if (!wasHalfOpenProbe)
        {
            Volatile.Write(ref _consecutiveFailures, 0);
            return;
        }

        // Ignora probe orfa/substituida por reclaim
        if (probeToken != Volatile.Read(ref _probeToken) ||
            (CircuitState)Volatile.Read(ref _state) != CircuitState.HalfOpen)
        {
            return;
        }

        if (Interlocked.CompareExchange(ref _state, (int)CircuitState.Closed, (int)CircuitState.HalfOpen) != (int)CircuitState.HalfOpen)
        {
            return;
        }

        Volatile.Write(ref _consecutiveFailures, 0);
        Volatile.Write(ref _cooldownUntilTick, _tickProvider() + _cooldownMs);
        Volatile.Write(ref _probeStartedTick, 0);
        Volatile.Write(ref _halfOpenProbeInFlight, 0);
        _logger?.LogInformation("CircuitBreaker '{Name}' transitioned HalfOpen -> Closed (cooldownMs={CooldownMs}).", _name, _cooldownMs);
    }

    public void ReleaseHalfOpenProbe() =>
        ReleaseHalfOpenProbe(Volatile.Read(ref _probeToken));

    public void ReleaseHalfOpenProbe(long probeToken)
    {
        if (probeToken != Volatile.Read(ref _probeToken) ||
            (CircuitState)Volatile.Read(ref _state) != CircuitState.HalfOpen)
        {
            return;
        }

        Volatile.Write(ref _probeStartedTick, 0);
        Volatile.Write(ref _halfOpenProbeInFlight, 0);
        _logger?.LogDebug("CircuitBreaker '{Name}' released cancelled HalfOpen probe (token={Token}).", _name, probeToken);
    }

    public void RecordFailure(bool wasHalfOpenProbe) =>
        RecordFailure(wasHalfOpenProbe, Volatile.Read(ref _probeToken));

    public void RecordFailure(bool wasHalfOpenProbe, long probeToken)
    {
        if (wasHalfOpenProbe)
        {
            if (probeToken != Volatile.Read(ref _probeToken) ||
                (CircuitState)Volatile.Read(ref _state) != CircuitState.HalfOpen)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _state, (int)CircuitState.Open, (int)CircuitState.HalfOpen) != (int)CircuitState.HalfOpen)
            {
                return;
            }

            Volatile.Write(ref _openedUntilTick, _tickProvider() + _openDurationMs);
            Volatile.Write(ref _probeStartedTick, 0);
            Volatile.Write(ref _halfOpenProbeInFlight, 0);
            _logger?.LogWarning("CircuitBreaker '{Name}' transitioned HalfOpen -> Open (openDurationMs={OpenDurationMs}).", _name, _openDurationMs);
            return;
        }

        var failures = Interlocked.Increment(ref _consecutiveFailures);
        if (failures >= _failureThreshold)
        {
            if (Interlocked.CompareExchange(ref _state, (int)CircuitState.Open, (int)CircuitState.Closed) == (int)CircuitState.Closed)
            {
                Volatile.Write(ref _openedUntilTick, _tickProvider() + _openDurationMs);
                _logger?.LogWarning("CircuitBreaker '{Name}' transitioned Closed -> Open after {Failures} consecutive failures (openDurationMs={OpenDurationMs}).", _name, failures, _openDurationMs);
            }
        }
    }
}
