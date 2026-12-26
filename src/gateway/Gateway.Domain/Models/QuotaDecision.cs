namespace Gateway.Domain.Models;

/// <summary>
/// Modo de aplicacao da regra de limite de TPS em uma lane.
/// </summary>
public enum EnforcementMode
{
    /// <summary>Bloqueia com HTTP 429 quando a cota disponivel for excedida.</summary>
    Enforce = 0,

    /// <summary>Executa o calculo completo, marca X-Gateway-Decision: would_rate_limit, mas nao bloqueia.</summary>
    Shadow = 1
}

/// <summary>
/// Resultado semantico da avaliacao de admissao de TPS (Redis Lua ou fallback local).
/// </summary>
public enum QuotaDecisionKind
{
    AllowedOwn = 0,
    AllowedBorrowed = 1,
    DeniedGlobalLimit = 2,
    DeniedLaneDisabled = 3,
    DeniedLocalLimit = 4,
    ShadowWouldRateLimit = 5,
    DeniedClientQuota = 6
}

/// <summary>
/// Decisao de admissao retornada pelo limitador para uma requisicao.
/// Struct readonly para evitar alocacoes no hot path.
/// </summary>
public readonly record struct QuotaDecision(
    bool IsAllowed,
    QuotaDecisionKind Kind,
    int RemainingInWindow,
    int RetryAfterSeconds,
    string DecisionHeaderValue,
    int RetryAfterMs = 0);
