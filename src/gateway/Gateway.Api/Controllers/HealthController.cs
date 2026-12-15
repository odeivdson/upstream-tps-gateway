using Gateway.Application.Ports;
using Microsoft.AspNetCore.Mvc;

namespace Gateway.Api.Controllers;

/// <summary>
/// Endpoints semanticos de saude fora do limitador de TPS (nunca consomem cota dos 25 TPS).
/// </summary>
[ApiController]
[Route("health")]
public sealed class HealthController : ControllerBase
{
    private readonly ISnapshotProvider _snapshotProvider;
    private readonly ITokenValidator _tokenValidator;

    public HealthController(ISnapshotProvider snapshotProvider, ITokenValidator tokenValidator)
    {
        _snapshotProvider = snapshotProvider;
        _tokenValidator = tokenValidator;
    }

    /// <summary>
    /// Liveness probe: indica processo vivo, mesmo que Redis/Mongo estejam oscilando.
    /// </summary>
    [HttpGet("live")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    public IActionResult Live() => Ok(new { status = "live" });

    /// <summary>
    /// Readiness probe: pronto apenas apos carregar o primeiro snapshot valido do MongoDB e o JWKS inicial do Keycloak.
    /// </summary>
    [HttpGet("ready")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    public IActionResult Ready()
    {
        var snapshotReady = _snapshotProvider.IsInitialized;
        var jwksReady = _tokenValidator.IsInitialized;

        if (!snapshotReady || !jwksReady)
        {
            return StatusCode(StatusCodes.Status503ServiceUnavailable, new
            {
                status = "not_ready",
                snapshotReady,
                jwksReady
            });
        }

        return Ok(new
        {
            status = "ready",
            activeConfigVersion = _snapshotProvider.ActiveConfigVersion
        });
    }
}
