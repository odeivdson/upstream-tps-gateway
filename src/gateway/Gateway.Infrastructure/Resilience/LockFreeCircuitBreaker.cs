namespace Gateway.Infrastructure.Resilience;

public enum CircuitState
{
    Closed = 0,
    Open = 1,
    HalfOpen = 2
}

/// <summary>
/// Circuit breaker lock-free implementado exclusivamente com Volatile/Interlocked e Environment.TickCount64.
/// - Closed (0) -> Open (1) apos N falhas consecutivas ou timeout curto do Redis.
/// - Open (1) -> HalfOpen (2) apos openDurationMs, permitindo apenas 1 requisicao de sondagem (CompareExchange).
/// - HalfOpen (2) -> Closed (0) ativa janela de cooldown anti-split-brain (cooldownMs) para evitar
///   que o saldo residual do limitador local se some a janela zerada do Redis.
/// </summary>
public sealed class LockFreeCircuitBreaker
{
    private readonly int _failureThreshold;
    private readonly long _openDurationMs;
    private readonly long _cooldownMs;
    private readonly long _probeLeaseMs;
    private readonly Func<long> _tickProvider;

    private int _state = (int)CircuitState.Closed;
    private int _consecutiveFailures;
    private long _openedUntilTick;
    private int _halfOpenProbeInFlight;
    private long _probeStartedTick;
    private long _cooldownUntilTick;

    public LockFreeCircuitBreaker(
        int failureThreshold = 3,
        long openDurationMs = 5000,
        long cooldownMs = 1000,
        Func<long>? tickProvider = null,
        long probeLeaseMs = 5000)
    {
        _failureThreshold = Math.Max(1, failureThreshold);
        _openDurationMs = Math.Max(100, openDurationMs);
        _cooldownMs = Math.Max(0, cooldownMs);
        _probeLeaseMs = Math.Max(100, probeLeaseMs);
        _tickProvider = tickProvider ?? (() => Environment.TickCount64);
    }

    public CircuitState CurrentState => (CircuitState)Volatile.Read(ref _state);

    /// <summary>
    /// Indica se o circuito acabou de fechar e esta na janela de protecao anti-split-brain.
    /// </summary>
    public bool IsInCooldown => _tickProvider() < Volatile.Read(ref _cooldownUntilTick);

    public bool TryEnter(out bool isHalfOpenProbe)
    {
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

            // Transicao atomica Open -> HalfOpen com revalidacao anti-TOCTOU
            if (Interlocked.CompareExchange(ref _state, (int)CircuitState.HalfOpen, (int)CircuitState.Open) == (int)CircuitState.Open)
            {
                if (_tickProvider() < Volatile.Read(ref _openedUntilTick))
                {
                    Volatile.Write(ref _state, (int)CircuitState.Open);
                    isHalfOpenProbe = false;
                    return false;
                }
            }
        }

        // Em HalfOpen, apenas 1 thread vence o CompareExchange para sondar o Redis.
        // Se uma probe anterior excedeu probeLeaseMs (ex.: thread abortada/presa), permite reclaim.
        if (Interlocked.CompareExchange(ref _halfOpenProbeInFlight, 1, 0) == 0)
        {
            if ((CircuitState)Volatile.Read(ref _state) != CircuitState.HalfOpen)
            {
                Volatile.Write(ref _halfOpenProbeInFlight, 0);
                isHalfOpenProbe = false;
                return false;
            }

            Volatile.Write(ref _probeStartedTick, now);
            isHalfOpenProbe = true;
            return true;
        }

        // Reclaim de probe orfa caso tenha ultrapassado o lease
        var started = Volatile.Read(ref _probeStartedTick);
        if (started > 0 && (now - started) >= _probeLeaseMs &&
            (CircuitState)Volatile.Read(ref _state) == CircuitState.HalfOpen &&
            Interlocked.CompareExchange(ref _probeStartedTick, now, started) == started)
        {
            isHalfOpenProbe = true;
            return true;
        }

        isHalfOpenProbe = false;
        return false;
    }

    public void RecordSuccess(bool wasHalfOpenProbe)
    {
        Volatile.Write(ref _consecutiveFailures, 0);

        if (wasHalfOpenProbe)
        {
            // Ativa cooldown anti-split-brain antes de reabrir o circuito para o trafego normal
            Volatile.Write(ref _cooldownUntilTick, _tickProvider() + _cooldownMs);
            Volatile.Write(ref _state, (int)CircuitState.Closed);
            Volatile.Write(ref _probeStartedTick, 0);
            Volatile.Write(ref _halfOpenProbeInFlight, 0);
        }
    }

    /// <summary>
    /// Libera uma sondagem HalfOpen interrompida por cancelamento do cliente sem penalizar o Redis.
    /// </summary>
    public void ReleaseHalfOpenProbe()
    {
        Volatile.Write(ref _probeStartedTick, 0);
        Volatile.Write(ref _halfOpenProbeInFlight, 0);
    }

    public void RecordFailure(bool wasHalfOpenProbe)
    {
        if (wasHalfOpenProbe)
        {
            Volatile.Write(ref _openedUntilTick, _tickProvider() + _openDurationMs);
            Volatile.Write(ref _state, (int)CircuitState.Open);
            Volatile.Write(ref _probeStartedTick, 0);
            Volatile.Write(ref _halfOpenProbeInFlight, 0);
            return;
        }

        var failures = Interlocked.Increment(ref _consecutiveFailures);
        if (failures >= _failureThreshold)
        {
            // Apenas a thread que efetivamente transiciona Closed -> Open atualiza _openedUntilTick
            if (Interlocked.CompareExchange(ref _state, (int)CircuitState.Open, (int)CircuitState.Closed) == (int)CircuitState.Closed)
            {
                Volatile.Write(ref _openedUntilTick, _tickProvider() + _openDurationMs);
            }
        }
    }
}
