using System.Diagnostics;

namespace Gateway.Infrastructure.Resilience;

/// <summary>
/// Limitador circular local zero-alloc baseado em anel pre-alocado (long[]) e Stopwatch.GetTimestamp().
/// Projetado para o fallback quando o Redis esta em circuito Open:
/// - Zero alocacao por requisicao.
/// - Saida rapida sem spin (return false imediato se o slot mais antigo ainda estiver dentro da janela).
/// - Suporta janela fracionada (ex.: 1 req / 5.000 ms) para evitar starvation.
/// </summary>
public sealed class FastCircularWindowLimiter
{
    private readonly long[] _slots;
    private readonly long _windowTicks;
    private readonly long _ticksPerSecond;
    private readonly Func<long> _timestampProvider;
    private long _head;

    public int Capacity { get; }
    public int WindowMs { get; }

    public FastCircularWindowLimiter(
        int capacity,
        int windowMs = 1000,
        Func<long>? timestampProvider = null,
        long? ticksPerSecondOverride = null)
    {
        Capacity = Math.Max(0, capacity);
        WindowMs = Math.Max(1, windowMs);
        _timestampProvider = timestampProvider ?? Stopwatch.GetTimestamp;

        _ticksPerSecond = ticksPerSecondOverride ?? Stopwatch.Frequency;
        _windowTicks = (long)((WindowMs / 1000.0) * _ticksPerSecond);

        _slots = new long[Math.Max(1, Capacity)];
        Array.Fill(_slots, long.MinValue);
    }

    public bool TryAcquire() => TryAcquireWithSlot(out _, out _, out _);

    public bool TryAcquireWithSlot(out int slotIndex, out long acquiredTimestamp, out long previousTimestamp)
    {
        slotIndex = -1;
        acquiredTimestamp = 0;
        previousTimestamp = long.MinValue;

        if (Capacity <= 0)
            return false;

        var now = _timestampProvider();
        var len = _slots.Length;
        var startHead = Volatile.Read(ref _head);

        // Retry CAS limitado ao tamanho do anel: evita falsos 429 sob contencao concorrente
        // quando ainda existem slots vazios ou expirados no anel.
        for (var attempt = 0; attempt < len; attempt++)
        {
            var head = startHead + attempt;
            var idx = (int)((ulong)head % (ulong)len);
            var oldestInSlot = Volatile.Read(ref _slots[idx]);

            if (oldestInSlot != long.MinValue && (now - oldestInSlot) < _windowTicks)
            {
                continue;
            }

            if (Interlocked.CompareExchange(ref _slots[idx], now, oldestInSlot) == oldestInSlot)
            {
                // Avanca _head monotonicamente para reduzir contencao nas proximas chamadas
                long currentHead;
                var nextHead = head + 1;
                while ((currentHead = Volatile.Read(ref _head)) < nextHead)
                {
                    if (Interlocked.CompareExchange(ref _head, nextHead, currentHead) == currentHead)
                        break;
                }

                slotIndex = idx;
                acquiredTimestamp = now;
                previousTimestamp = oldestInSlot;
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Reverte a reserva de um slot caso um limitador composto (ex.: InstanceLimiter) negue a admissao.
    /// </summary>
    public void Rollback(int slotIndex, long acquiredTimestamp, long previousTimestamp)
    {
        if (slotIndex < 0 || slotIndex >= _slots.Length)
            return;

        Interlocked.CompareExchange(ref _slots[slotIndex], previousTimestamp, acquiredTimestamp);
    }

    public int GetRetryAfterMs()
    {
        if (Capacity <= 0)
            return WindowMs;

        var now = _timestampProvider();
        var minRemainingTicks = long.MaxValue;
        for (var i = 0; i < _slots.Length; i++)
        {
            var ts = Volatile.Read(ref _slots[i]);
            if (ts == long.MinValue)
                return 1;

            var remaining = (ts + _windowTicks) - now;
            if (remaining <= 0)
                return 1;

            if (remaining < minRemainingTicks)
                minRemainingTicks = remaining;
        }

        if (minRemainingTicks == long.MaxValue)
            return WindowMs;

        var ms = (int)Math.Ceiling((minRemainingTicks * 1000.0) / _ticksPerSecond);
        return Math.Clamp(ms, 1, WindowMs);
    }

    public int RetryAfterSeconds => Math.Max(1, (int)Math.Ceiling(GetRetryAfterMs() / 1000.0));
}
