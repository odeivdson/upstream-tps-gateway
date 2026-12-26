using Gateway.Application.Ports;
using Gateway.Domain.Validation;
using Gateway.Infrastructure.Config;
using Microsoft.AspNetCore.Mvc;
using StackExchange.Redis;

namespace Gateway.Api.Controllers;

public sealed record ConfigUpdateRequest(
    long ExpectedPreviousVersion,
    long ConfigVersion,
    int GlobalMaxTps,
    int SafetyMarginTps,
    IReadOnlyList<RawLaneConfig> Lanes,
    IReadOnlyList<RawUpstreamConfig>? Upstreams = null);

public sealed record ConfigValidateRequest(
    long ConfigVersion,
    int GlobalMaxTps,
    int SafetyMarginTps,
    IReadOnlyList<RawLaneConfig> Lanes,
    IReadOnlyList<RawUpstreamConfig>? Upstreams = null);

/// <summary>
/// Control-Plane API protegida por RBAC (fail-closed sem CONFIG_ADMIN_CLIENT_IDS)
/// com validacao JWT assincrona, dry-run, CAS, historico e rollback em 1 clique.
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
    private readonly bool _requireHttpsUpstreams;
    private readonly IReadOnlySet<string>? _allowedUpstreamHosts;

    public InternalConfigController(
        ITokenValidator tokenValidator,
        IConfigMutationStore mutationStore,
        IConnectionMultiplexer? redis,
        IConfiguration configuration,
        MongoConfigOptions? configOptions = null)
    {
        _tokenValidator = tokenValidator;
        _mutationStore = mutationStore;
        _redis = redis;
        _requireHttpsUpstreams = configOptions?.RequireHttpsUpstreams ?? false;
        _allowedUpstreamHosts = configOptions?.AllowedUpstreamHosts;

        // Fail-closed: nunca faz fallback para svc-readonly-ops (cliente somente-leitura)
        var rawAdmins = configuration["CONFIG_ADMIN_CLIENT_IDS"];
        _allowedAdminClients = string.IsNullOrWhiteSpace(rawAdmins)
            ? new HashSet<string>(StringComparer.Ordinal)
            : new HashSet<string>(
                rawAdmins.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries),
                StringComparer.Ordinal);
    }

    [HttpPost("validate")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    [ProducesResponseType(StatusCodes.Status403Forbidden)]
    public async Task<IActionResult> ValidateConfigAsync([FromBody] ConfigValidateRequest request, CancellationToken cancellationToken)
    {
        var (authError, _) = await AuthorizeAdminAsync(cancellationToken);
        if (authError is not null)
            return authError;

        var raw = new RawGatewayConfig(
            request.ConfigVersion,
            string.Empty,
            request.GlobalMaxTps,
            request.SafetyMarginTps,
            request.Lanes,
            Upstreams: request.Upstreams);

        var result = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow, _requireHttpsUpstreams, _allowedUpstreamHosts);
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
        var (authError, clientId) = await AuthorizeAdminAsync(cancellationToken);
        if (authError is not null)
            return authError;

        var raw = new RawGatewayConfig(
            request.ConfigVersion,
            string.Empty,
            request.GlobalMaxTps,
            request.SafetyMarginTps,
            request.Lanes,
            Upstreams: request.Upstreams);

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
        var (authError, _) = await AuthorizeAdminAsync(cancellationToken);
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
        var (authError, clientId) = await AuthorizeAdminAsync(cancellationToken);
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

    private async Task<(IActionResult? Error, string? ClientId)> AuthorizeAdminAsync(CancellationToken cancellationToken)
    {
        var auth = await _tokenValidator.ValidateBearerHeaderAsync(Request.Headers.Authorization.ToString(), cancellationToken);
        if (!auth.IsValid)
        {
            return (Unauthorized(new { error = "unauthorized" }), null);
        }

        if (_allowedAdminClients.Count == 0 ||
            string.IsNullOrEmpty(auth.ClientId) ||
            !_allowedAdminClients.Contains(auth.ClientId))
        {
            return (StatusCode(StatusCodes.Status403Forbidden, new { error = "forbidden" }), auth.ClientId);
        }

        return (null, auth.ClientId);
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
