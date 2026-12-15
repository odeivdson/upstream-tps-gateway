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
    private readonly Func<long> _tickProvider;

    private int _state = (int)CircuitState.Closed;
    private int _consecutiveFailures;
    private long _openedUntilTick;
    private int _halfOpenProbeInFlight;
    private long _cooldownUntilTick;

    public LockFreeCircuitBreaker(
        int failureThreshold = 3,
        long openDurationMs = 5000,
        long cooldownMs = 1000,
        Func<long>? tickProvider = null)
    {
        _failureThreshold = Math.Max(1, failureThreshold);
        _openDurationMs = Math.Max(100, openDurationMs);
        _cooldownMs = Math.Max(0, cooldownMs);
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

        if (state == CircuitState.Open)
        {
            var now = _tickProvider();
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

        // Em HalfOpen, apenas 1 thread vence o CompareExchange para sondar o Redis
        if (Interlocked.CompareExchange(ref _halfOpenProbeInFlight, 1, 0) == 0)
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
            Volatile.Write(ref _halfOpenProbeInFlight, 0);
        }
    }

    public void RecordFailure(bool wasHalfOpenProbe)
    {
        if (wasHalfOpenProbe)
        {
            Volatile.Write(ref _openedUntilTick, _tickProvider() + _openDurationMs);
            Volatile.Write(ref _state, (int)CircuitState.Open);
            Volatile.Write(ref _halfOpenProbeInFlight, 0);
            return;
        }

        var failures = Interlocked.Increment(ref _consecutiveFailures);
        if (failures >= _failureThreshold)
        {
            Volatile.Write(ref _openedUntilTick, _tickProvider() + _openDurationMs);
            Interlocked.CompareExchange(ref _state, (int)CircuitState.Open, (int)CircuitState.Closed);
        }
    }
}
