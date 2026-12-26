using Gateway.Application.Ports;
using Gateway.Infrastructure.Resilience;
using Microsoft.AspNetCore.Mvc;

namespace Gateway.Api.Controllers;

/// <summary>
/// Endpoints diagnosticos somente-leitura protegidos por JWT assincrono (fora do limitador de TPS).
/// </summary>
[ApiController]
[Route("_internal")]
public sealed class InternalDiagnosticsController : ControllerBase
{
    private readonly ITokenValidator _tokenValidator;
    private readonly ISnapshotProvider _snapshotProvider;
    private readonly LockFreeCircuitBreaker _circuitBreaker;
    private readonly IAimdController _aimd;
    private readonly IReplicaDiscovery _replicaDiscovery;
    private readonly UpstreamCircuitBreakerRegistry? _upstreamCircuitBreakers;
    private readonly HashSet<string> _allowedDiagnosticsClients;

    public InternalDiagnosticsController(
        ITokenValidator tokenValidator,
        ISnapshotProvider snapshotProvider,
        LockFreeCircuitBreaker circuitBreaker,
        IAimdController aimd,
        IReplicaDiscovery replicaDiscovery,
        IConfiguration configuration,
        UpstreamCircuitBreakerRegistry? upstreamCircuitBreakers = null)
    {
        _tokenValidator = tokenValidator;
        _snapshotProvider = snapshotProvider;
        _circuitBreaker = circuitBreaker;
        _aimd = aimd;
        _replicaDiscovery = replicaDiscovery;
        _upstreamCircuitBreakers = upstreamCircuitBreakers;

        var allowedRaw = configuration["DIAGNOSTICS_ALLOWED_CLIENT_IDS"];
        var clients = string.IsNullOrWhiteSpace(allowedRaw)
            ? new[] { "svc-readonly-ops" }
            : allowedRaw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        _allowedDiagnosticsClients = new HashSet<string>(clients, StringComparer.Ordinal);
    }

    [HttpGet("status")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    [ProducesResponseType(StatusCodes.Status403Forbidden)]
    public async Task<IActionResult> GetStatusAsync(CancellationToken cancellationToken)
    {
        var auth = await _tokenValidator.ValidateBearerHeaderAsync(Request.Headers.Authorization.ToString(), cancellationToken);
        if (!auth.IsValid)
        {
            return Unauthorized(new { error = "unauthorized" });
        }

        if (!IsDiagnosticsAuthorized(auth.ClientId))
        {
            return StatusCode(StatusCodes.Status403Forbidden, new { error = "forbidden" });
        }

        var snapshot = _snapshotProvider.GetCurrentSnapshot();
        var effectiveMax = snapshot is null
            ? 0
            : _aimd.GetEffectiveGlobalMaxTps(snapshot.GlobalMaxTps, snapshot.SafetyMarginTps);

        IReadOnlyDictionary<string, int>? upstreamReductions = _aimd switch
        {
            AimdCeilingController local => local.GetReductionSnapshot(),
            RedisClusterAimdController cluster => cluster.GetReductionSnapshot(),
            _ => null
        };

        return Ok(new
        {
            activeConfigVersion = _snapshotProvider.ActiveConfigVersion,
            lastRejectedVersion = _snapshotProvider.LastRejectedVersion,
            lastValidationError = _snapshotProvider.LastValidationError,
            globalMaxTps = snapshot?.GlobalMaxTps ?? 0,
            effectiveGlobalMaxTps = effectiveMax,
            aimdReductionTps = _aimd.CurrentReductionTps,
            aimdReductionByUpstream = upstreamReductions,
            circuitBreakerState = _circuitBreaker.CurrentState.ToString(),
            inAntiSplitBrainCooldown = _circuitBreaker.IsInCooldown,
            activeReplicas = _replicaDiscovery.GetActiveReplicaCount(),
            upstreamCircuitBreakers = _upstreamCircuitBreakers?.GetStates()
        });
    }

    [HttpGet("snapshot")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    [ProducesResponseType(StatusCodes.Status403Forbidden)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    public async Task<IActionResult> GetSnapshotAsync(CancellationToken cancellationToken)
    {
        var auth = await _tokenValidator.ValidateBearerHeaderAsync(Request.Headers.Authorization.ToString(), cancellationToken);
        if (!auth.IsValid)
        {
            return Unauthorized(new { error = "unauthorized" });
        }

        if (!IsDiagnosticsAuthorized(auth.ClientId))
        {
            return StatusCode(StatusCodes.Status403Forbidden, new { error = "forbidden" });
        }

        var snapshot = _snapshotProvider.GetCurrentSnapshot();
        if (snapshot is null)
        {
            return StatusCode(StatusCodes.Status503ServiceUnavailable, new { error = "snapshot_not_loaded" });
        }

        return Ok(new
        {
            snapshot.ConfigVersion,
            snapshot.PreviousConfigVersion,
            snapshot.UpdatedBy,
            snapshot.UpdatedAt,
            snapshot.ConfigHash,
            snapshot.GlobalMaxTps,
            snapshot.SafetyMarginTps,
            snapshot.LoadedAtUtc,
            upstreams = snapshot.Upstreams,
            lanes = snapshot.Lanes.Select(l => new
            {
                l.Id,
                l.BaseTps,
                l.Priority,
                l.Enabled,
                enforcementMode = l.EnforcementMode.ToString().ToLowerInvariant(),
                l.AllowedClientIds,
                l.Routes,
                l.UpstreamId,
                l.MaxTpsPerClient
            })
        });
    }

    private bool IsDiagnosticsAuthorized(string? clientId) =>
        !string.IsNullOrEmpty(clientId) && _allowedDiagnosticsClients.Contains(clientId);
}
