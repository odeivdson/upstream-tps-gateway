using Gateway.Application.Ports;
using Gateway.Domain.Validation;
using Microsoft.AspNetCore.Mvc;
using StackExchange.Redis;

namespace Gateway.Api.Controllers;

public sealed record ConfigUpdateRequest(
    long ExpectedPreviousVersion,
    long ConfigVersion,
    int GlobalMaxTps,
    int SafetyMarginTps,
    IReadOnlyList<RawLaneConfig> Lanes);

public sealed record ConfigValidateRequest(
    long ConfigVersion,
    int GlobalMaxTps,
    int SafetyMarginTps,
    IReadOnlyList<RawLaneConfig> Lanes);

/// <summary>
/// Control-Plane API protegida por RBAC para validacao dry-run, atualizacao com CAS,
/// historico de auditoria e rollback em 1 clique da configuracao dinamica do gateway.
/// </summary>
[ApiController]
[Route("_internal/config")]
public sealed class InternalConfigController : ControllerBase
{
    private const string ConfigInvalidateChannel = "gw:config:invalidate";

    private readonly ITokenValidator _tokenValidator;
    private readonly IConfigMutationStore _mutationStore;
    private readonly IConnectionMultiplexer? _redis;
    private readonly HashSet<string> _allowedAdminClients;

    public InternalConfigController(
        ITokenValidator tokenValidator,
        IConfigMutationStore mutationStore,
        IConnectionMultiplexer? redis,
        IConfiguration configuration)
    {
        _tokenValidator = tokenValidator;
        _mutationStore = mutationStore;
        _redis = redis;

        var rawAdmins = configuration["CONFIG_ADMIN_CLIENT_IDS"];
        var clients = string.IsNullOrWhiteSpace(rawAdmins)
            ? new[] { "svc-readonly-ops" }
            : rawAdmins.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        _allowedAdminClients = new HashSet<string>(clients, StringComparer.Ordinal);
    }

    [HttpPost("validate")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    [ProducesResponseType(StatusCodes.Status403Forbidden)]
    public IActionResult ValidateConfig([FromBody] ConfigValidateRequest request)
    {
        var authError = AuthorizeAdmin(out _);
        if (authError is not null)
            return authError;

        var raw = new RawGatewayConfig(
            request.ConfigVersion,
            string.Empty,
            request.GlobalMaxTps,
            request.SafetyMarginTps,
            request.Lanes);

        var result = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow);
        if (!result.IsValid || result.Snapshot is null)
        {
            return BadRequest(new { valid = false, error = result.ErrorMessage });
        }

        return Ok(new
        {
            valid = true,
            configVersion = result.Snapshot.ConfigVersion,
            globalMaxTps = result.Snapshot.GlobalMaxTps,
            safetyMarginTps = result.Snapshot.SafetyMarginTps,
            effectiveCeilingTps = result.Snapshot.GlobalMaxTps - result.Snapshot.SafetyMarginTps,
            laneCount = result.Snapshot.Lanes.Count
        });
    }

    [HttpPut]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    [ProducesResponseType(StatusCodes.Status403Forbidden)]
    [ProducesResponseType(StatusCodes.Status409Conflict)]
    public async Task<IActionResult> UpdateConfigAsync([FromBody] ConfigUpdateRequest request, CancellationToken cancellationToken)
    {
        var authError = AuthorizeAdmin(out var clientId);
        if (authError is not null)
            return authError;

        var raw = new RawGatewayConfig(
            request.ConfigVersion,
            string.Empty,
            request.GlobalMaxTps,
            request.SafetyMarginTps,
            request.Lanes);

        var outcome = await _mutationStore.UpdateConfigAsync(
            raw,
            request.ExpectedPreviousVersion,
            clientId ?? "control-plane",
            cancellationToken);

        if (!outcome.Succeeded || outcome.Snapshot is null)
        {
            return StatusCode(outcome.StatusCode, new
            {
                error = outcome.ErrorCode,
                message = outcome.ErrorMessage
            });
        }

        await TryPublishInvalidationHintAsync(outcome.Snapshot.ConfigVersion);

        return Ok(new
        {
            configVersion = outcome.Snapshot.ConfigVersion,
            previousConfigVersion = outcome.Snapshot.PreviousConfigVersion,
            updatedBy = outcome.Snapshot.UpdatedBy,
            updatedAt = outcome.Snapshot.UpdatedAt,
            globalMaxTps = outcome.Snapshot.GlobalMaxTps,
            safetyMarginTps = outcome.Snapshot.SafetyMarginTps,
            laneCount = outcome.Snapshot.Lanes.Count
        });
    }

    [HttpGet("history")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    [ProducesResponseType(StatusCodes.Status403Forbidden)]
    public async Task<IActionResult> GetHistoryAsync([FromQuery] int limit = 20, CancellationToken cancellationToken = default)
    {
        var authError = AuthorizeAdmin(out _);
        if (authError is not null)
            return authError;

        var history = await _mutationStore.GetHistoryAsync(limit, cancellationToken);
        return Ok(history);
    }

    [HttpPost("rollback/{version:long}")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    [ProducesResponseType(StatusCodes.Status403Forbidden)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> RollbackAsync(long version, CancellationToken cancellationToken)
    {
        var authError = AuthorizeAdmin(out var clientId);
        if (authError is not null)
            return authError;

        var outcome = await _mutationStore.RollbackToVersionAsync(
            version,
            clientId ?? "control-plane",
            cancellationToken);

        if (!outcome.Succeeded || outcome.Snapshot is null)
        {
            return StatusCode(outcome.StatusCode, new
            {
                error = outcome.ErrorCode,
                message = outcome.ErrorMessage
            });
        }

        await TryPublishInvalidationHintAsync(outcome.Snapshot.ConfigVersion);

        return Ok(new
        {
            rolledBackToVersion = version,
            configVersion = outcome.Snapshot.ConfigVersion,
            previousConfigVersion = outcome.Snapshot.PreviousConfigVersion,
            updatedBy = outcome.Snapshot.UpdatedBy,
            updatedAt = outcome.Snapshot.UpdatedAt
        });
    }

    private IActionResult? AuthorizeAdmin(out string? clientId)
    {
        var auth = _tokenValidator.ValidateBearerHeader(Request.Headers.Authorization.ToString().AsSpan());
        if (!auth.IsValid)
        {
            clientId = null;
            return Unauthorized(new { error = "unauthorized" });
        }

        clientId = auth.ClientId;
        if (string.IsNullOrEmpty(clientId) || !_allowedAdminClients.Contains(clientId))
        {
            return StatusCode(StatusCodes.Status403Forbidden, new { error = "forbidden" });
        }

        return null;
    }

    private async Task TryPublishInvalidationHintAsync(long version)
    {
        try
        {
            if (_redis is { IsConnected: true })
            {
                var sub = _redis.GetSubscriber();
                await sub.PublishAsync(RedisChannel.Literal(ConfigInvalidateChannel), version.ToString());
            }
        }
        catch
        {
            // Best-effort: outras replicas ainda convergem via polling do MongoDB
        }
    }
}
