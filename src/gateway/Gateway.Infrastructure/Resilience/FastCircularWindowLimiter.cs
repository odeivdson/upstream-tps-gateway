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

        var freq = ticksPerSecondOverride ?? Stopwatch.Frequency;
        _windowTicks = (long)((WindowMs / 1000.0) * freq);

        _slots = new long[Math.Max(1, Capacity)];
        Array.Fill(_slots, long.MinValue);
    }

    public bool TryAcquire()
    {
        if (Capacity <= 0)
            return false;

        var now = _timestampProvider();
        var head = Volatile.Read(ref _head);
        var idx = (int)((ulong)head % (ulong)_slots.Length);
        var oldestInSlot = Volatile.Read(ref _slots[idx]);

        // Saida rapida sem spin: se o slot ainda esta dentro da janela, rejeita imediatamente
        if (oldestInSlot != long.MinValue && (now - oldestInSlot) < _windowTicks)
        {
            return false;
        }

        // CAS atomico no proprio slot antes de avancar _head: impede corrida em rajadas concorrentes
        if (Interlocked.CompareExchange(ref _slots[idx], now, oldestInSlot) != oldestInSlot)
        {
            return false;
        }

        Interlocked.CompareExchange(ref _head, head + 1, head);
        return true;
    }

    public int RetryAfterSeconds => Math.Max(1, (int)Math.Ceiling(WindowMs / 1000.0));
}
