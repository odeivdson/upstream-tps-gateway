using Gateway.Application.Ports;
using Gateway.Infrastructure.Resilience;
using Microsoft.AspNetCore.Mvc;

namespace Gateway.Api.Controllers;

/// <summary>
/// Endpoints diagnosticos somente-leitura protegidos por JWT (fora do limitador de 25 TPS).
/// Permitem inspecao operacional pelo PM/SRE sem necessidade de UI.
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

    public InternalDiagnosticsController(
        ITokenValidator tokenValidator,
        ISnapshotProvider snapshotProvider,
        LockFreeCircuitBreaker circuitBreaker,
        IAimdController aimd,
        IReplicaDiscovery replicaDiscovery)
    {
        _tokenValidator = tokenValidator;
        _snapshotProvider = snapshotProvider;
        _circuitBreaker = circuitBreaker;
        _aimd = aimd;
        _replicaDiscovery = replicaDiscovery;
    }

    [HttpGet("status")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    public IActionResult GetStatus()
    {
        var auth = _tokenValidator.ValidateBearerHeader(Request.Headers.Authorization.ToString().AsSpan());
        if (!auth.IsValid)
        {
            return Unauthorized(new { error = auth.FailureReason });
        }

        var snapshot = _snapshotProvider.GetCurrentSnapshot();
        var effectiveMax = snapshot is null
            ? 0
            : _aimd.GetEffectiveGlobalMaxTps(snapshot.GlobalMaxTps, snapshot.SafetyMarginTps);

        return Ok(new
        {
            activeConfigVersion = _snapshotProvider.ActiveConfigVersion,
            lastRejectedVersion = _snapshotProvider.LastRejectedVersion,
            lastValidationError = _snapshotProvider.LastValidationError,
            globalMaxTps = snapshot?.GlobalMaxTps ?? 0,
            effectiveGlobalMaxTps = effectiveMax,
            aimdReductionTps = _aimd.CurrentReductionTps,
            circuitBreakerState = _circuitBreaker.CurrentState.ToString(),
            inAntiSplitBrainCooldown = _circuitBreaker.IsInCooldown,
            activeReplicas = _replicaDiscovery.GetActiveReplicaCount()
        });
    }

    [HttpGet("snapshot")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    public IActionResult GetSnapshot()
    {
        var auth = _tokenValidator.ValidateBearerHeader(Request.Headers.Authorization.ToString().AsSpan());
        if (!auth.IsValid)
        {
            return Unauthorized(new { error = auth.FailureReason });
        }

        var snapshot = _snapshotProvider.GetCurrentSnapshot();
        if (snapshot is null)
        {
            return StatusCode(StatusCodes.Status503ServiceUnavailable, new { error = "snapshot_not_loaded" });
        }

        return Ok(new
        {
            snapshot.ConfigVersion,
            snapshot.ConfigHash,
            snapshot.GlobalMaxTps,
            snapshot.SafetyMarginTps,
            snapshot.LoadedAtUtc,
            lanes = snapshot.Lanes.Select(l => new
            {
                l.Id,
                l.BaseTps,
                l.Priority,
                l.Enabled,
                enforcementMode = l.EnforcementMode.ToString().ToLowerInvariant(),
                l.AllowedClientIds,
                l.Routes
            })
        });
    }
}
