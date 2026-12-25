using Gateway.Application.Ports;

namespace Gateway.Infrastructure.Resilience;

/// <summary>
/// Controlador AIMD (Additive Increase / Multiplicative Decrease) lock-free.
/// Reduz temporariamente o teto efetivo quando o fornecedor retorna HTTP 429 inesperado
/// e recupera gradualmente apos sequencia estavel de respostas sem 429.
/// </summary>
public sealed class AimdCeilingController : IAimdController
{
    private readonly int _recoverySuccessThreshold;
    private readonly int _maxReductionTps;
    private readonly long _decreaseCooldownMs;
    private readonly Func<long> _tickProvider;
    private int _reductionTps;
    private int _consecutiveHealthy;
    private int _lastConfiguredGlobalMax = 25;
    private int _lastSafetyMargin;
    private long _lastDecreaseTick = long.MinValue;

    public AimdCeilingController(
        int recoverySuccessThreshold = 50,
        int maxReductionTps = 10,
        long decreaseCooldownMs = 0,
        Func<long>? tickProvider = null)
    {
        _recoverySuccessThreshold = Math.Max(1, recoverySuccessThreshold);
        _maxReductionTps = Math.Max(1, maxReductionTps);
        _decreaseCooldownMs = Math.Max(0, decreaseCooldownMs);
        _tickProvider = tickProvider ?? (() => Environment.TickCount64);
    }

    public int CurrentReductionTps => Volatile.Read(ref _reductionTps);

    public int CurrentEffectiveMaxTps
    {
        get
        {
            var baseEffective = Math.Max(1, Volatile.Read(ref _lastConfiguredGlobalMax) - Volatile.Read(ref _lastSafetyMargin));
            return Math.Max(1, baseEffective - Volatile.Read(ref _reductionTps));
        }
    }

    public int GetEffectiveGlobalMaxTps(int configuredGlobalMaxTps, int safetyMarginTps)
    {
        Volatile.Write(ref _lastConfiguredGlobalMax, configuredGlobalMaxTps);
        Volatile.Write(ref _lastSafetyMargin, Math.Max(0, safetyMarginTps));
        var baseEffective = Math.Max(1, configuredGlobalMaxTps - Math.Max(0, safetyMarginTps));
        var reduction = Volatile.Read(ref _reductionTps);
        return Math.Max(1, baseEffective - reduction);
    }

    public void RecordUpstreamStatus(int statusCode)
    {
        if (statusCode == 429)
        {
            Volatile.Write(ref _consecutiveHealthy, 0);

            if (_decreaseCooldownMs > 0)
            {
                var now = _tickProvider();
                var last = Volatile.Read(ref _lastDecreaseTick);
                if (last != long.MinValue && (now - last) < _decreaseCooldownMs)
                {
                    return;
                }

                if (Interlocked.CompareExchange(ref _lastDecreaseTick, now, last) != last)
                {
                    return;
                }
            }

            // Multiplicative/step decrease protegido contra overflow
            int current, next;
            do
            {
                current = Volatile.Read(ref _reductionTps);
                next = Math.Min(_maxReductionTps, current == 0 ? 2 : current * 2);
            } while (Interlocked.CompareExchange(ref _reductionTps, next, current) != current);
            return;
        }

        // Apenas respostas 2xx/3xx indicam saude real do upstream (nao contar 400/404 ou 5xx)
        if (statusCode is >= 200 and < 400)
        {
            var currentReduction = Volatile.Read(ref _reductionTps);
            if (currentReduction <= 0)
                return;

            var streak = Interlocked.Increment(ref _consecutiveHealthy);
            if (streak >= _recoverySuccessThreshold &&
                Interlocked.CompareExchange(ref _consecutiveHealthy, 0, streak) == streak)
            {
                // Additive increase (reduz a penalidade em 1 TPS)
                int current, next;
                do
                {
                    current = Volatile.Read(ref _reductionTps);
                    next = Math.Max(0, current - 1);
                } while (Interlocked.CompareExchange(ref _reductionTps, next, current) != current);
            }
        }
    }
}
