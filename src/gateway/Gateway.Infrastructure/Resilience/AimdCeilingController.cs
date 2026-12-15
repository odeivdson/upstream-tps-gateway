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
    private int _reductionTps;
    private int _consecutiveNon429;
    private int _lastConfiguredGlobalMax = 25;
    private int _lastSafetyMargin;

    public AimdCeilingController(int recoverySuccessThreshold = 50, int maxReductionTps = 10)
    {
        _recoverySuccessThreshold = Math.Max(1, recoverySuccessThreshold);
        _maxReductionTps = Math.Max(1, maxReductionTps);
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
            Volatile.Write(ref _consecutiveNon429, 0);
            // Multiplicative/step decrease protegido contra overflow
            int current, next;
            do
            {
                current = Volatile.Read(ref _reductionTps);
                next = Math.Min(_maxReductionTps, current == 0 ? 2 : current * 2);
            } while (Interlocked.CompareExchange(ref _reductionTps, next, current) != current);
            return;
        }

        if (statusCode is >= 200 and < 500)
        {
            var currentReduction = Volatile.Read(ref _reductionTps);
            if (currentReduction <= 0)
                return;

            var streak = Interlocked.Increment(ref _consecutiveNon429);
            if (streak >= _recoverySuccessThreshold &&
                Interlocked.CompareExchange(ref _consecutiveNon429, 0, streak) == streak)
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
