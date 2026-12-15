using System.Diagnostics;
using Gateway.Application.Ports;
using Gateway.Domain.Models;
using Microsoft.AspNetCore.Mvc;
using Yarp.ReverseProxy.Forwarder;

namespace Gateway.Api.Controllers;

/// <summary>
/// Endpoint catch-all transparente que valida JWT, resolve a lane por longest-prefix,
/// aplica controle de TPS/prioridade e encaminha o payload bruto via YARP IHttpForwarder.
/// </summary>
[ApiController]
public sealed class GatewayProxyController : ControllerBase
{
    private static readonly ForwarderRequestConfig ForwarderConfig = new()
    {
        ActivityTimeout = TimeSpan.FromSeconds(30)
    };

    private static readonly object LaneItemKey = new();
    private static readonly object DecisionItemKey = new();

    private readonly ITokenValidator _tokenValidator;
    private readonly ISnapshotProvider _snapshotProvider;
    private readonly IRateLimiter _rateLimiter;
    private readonly IGatewayTelemetry _telemetry;
    private readonly IHttpForwarder _forwarder;
    private readonly HttpMessageInvoker _upstreamInvoker;
    private readonly GatewayHttpTransformer _sharedTransformer;
    private readonly string _upstreamBaseUrl;

    public GatewayProxyController(
        ITokenValidator tokenValidator,
        ISnapshotProvider snapshotProvider,
        IRateLimiter rateLimiter,
        IUpstreamAuthProvider upstreamAuthProvider,
        IAimdController aimd,
        IGatewayTelemetry telemetry,
        IHttpForwarder forwarder,
        HttpMessageInvoker upstreamInvoker,
        IConfiguration configuration)
    {
        _tokenValidator = tokenValidator;
        _snapshotProvider = snapshotProvider;
        _rateLimiter = rateLimiter;
        _telemetry = telemetry;
        _forwarder = forwarder;
        _upstreamInvoker = upstreamInvoker;
        _sharedTransformer = new GatewayHttpTransformer(upstreamAuthProvider, aimd, telemetry);
        _upstreamBaseUrl = configuration["UPSTREAM_BASE_URL"] ?? "http://localhost:3001";
    }

    /// <summary>
    /// Encaminha qualquer metodo HTTP e path dinamico ao fornecedor respeitando cota de 25 TPS e prioridade.
    /// </summary>
    [Route("{**catchAll}")]
    [AcceptVerbs("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    [ProducesResponseType(StatusCodes.Status403Forbidden)]
    [ProducesResponseType(StatusCodes.Status429TooManyRequests)]
    [ProducesResponseType(StatusCodes.Status502BadGateway)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    [ProducesResponseType(StatusCodes.Status504GatewayTimeout)]
    public async Task ForwardAsync()
    {
        var reqStart = Stopwatch.GetTimestamp();
        var pathValue = Request.Path.Value ?? "/";

        // Rotas operacionais ficam explicitamente fora do catch-all e do limitador de TPS
        if (IsOperationalPath(pathValue))
        {
            Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
            return;
        }

        // 1. Autenticacao local via JWT + cache JWKS (antes de consumir cota de TPS)
        var authHeader = Request.Headers.Authorization.ToString();
        var authOutcome = _tokenValidator.ValidateBearerHeader(authHeader.AsSpan());
        if (!authOutcome.IsValid)
        {
            _telemetry.RecordAuthFailure(authOutcome.FailureReason ?? "unauthorized");
            Response.StatusCode = StatusCodes.Status401Unauthorized;
            return;
        }

        // 2. Snapshot imutavel em memoria (Volatile.Read)
        var snapshot = _snapshotProvider.GetCurrentSnapshot();
        if (snapshot is null)
        {
            Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            return;
        }

        // 3. Resolucao deterministica de lane (method + longest-prefix ou default)
        var lane = snapshot.RouteMatcher.Match(Request.Method.AsSpan(), pathValue.AsSpan());

        // 4. Autorizacao opcional por allowedClientIds da lane
        if (!lane.IsClientAuthorized(authOutcome.ClientId))
        {
            _telemetry.RecordAuthFailure("lane_forbidden");
            Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        // 5. Admissao de TPS (Redis Lua ou fallback circular lock-free)
        var decision = await _rateLimiter.TryAcquireAsync(snapshot, lane, HttpContext.RequestAborted);
        if (!decision.IsAllowed)
        {
            if (decision.Kind == QuotaDecisionKind.DeniedLaneDisabled)
            {
                Response.Headers["X-Gateway-Decision"] = "lane_disabled";
                Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
                _telemetry.RecordRequest(lane.Id, 503, "lane_disabled", GetElapsedMs(reqStart));
                return;
            }

            Response.Headers["Retry-After"] = decision.RetryAfterSeconds.ToString();
            Response.Headers["X-RateLimit-Remaining"] = "0";
            Response.Headers["X-Gateway-Decision"] = decision.DecisionHeaderValue;
            Response.StatusCode = StatusCodes.Status429TooManyRequests;
            _telemetry.RecordRequest(lane.Id, 429, decision.DecisionHeaderValue, GetElapsedMs(reqStart));
            return;
        }

        // 6. Proxy de fluxo bruto via YARP IHttpForwarder (zero alocacao de transformer por request)
        var upstreamStart = Stopwatch.GetTimestamp();
        HttpContext.Items[LaneItemKey] = lane;
        HttpContext.Items[DecisionItemKey] = decision;
        var error = await _forwarder.SendAsync(HttpContext, _upstreamBaseUrl, _upstreamInvoker, ForwarderConfig, _sharedTransformer);
        var upstreamMs = GetElapsedMs(upstreamStart);

        if (error != ForwarderError.None)
        {
            if (!HttpContext.RequestAborted.IsCancellationRequested && !Response.HasStarted)
            {
                var status = error == ForwarderError.RequestTimedOut
                    ? StatusCodes.Status504GatewayTimeout
                    : StatusCodes.Status502BadGateway;
                Response.StatusCode = status;
                _telemetry.RecordRequest(lane.Id, status, "upstream_error", GetElapsedMs(reqStart));
            }
            return;
        }

        var finalStatus = Response.StatusCode;
        _telemetry.RecordUpstreamDuration(lane.Id, finalStatus, upstreamMs);
        _telemetry.RecordRequest(lane.Id, finalStatus, decision.DecisionHeaderValue, GetElapsedMs(reqStart));
    }

    private static bool IsOperationalPath(string path) =>
        path.StartsWith("/health", StringComparison.OrdinalIgnoreCase) ||
        path.StartsWith("/_internal", StringComparison.OrdinalIgnoreCase) ||
        path.StartsWith("/metrics", StringComparison.OrdinalIgnoreCase) ||
        path.StartsWith("/swagger", StringComparison.OrdinalIgnoreCase);

    private static double GetElapsedMs(long startTimestamp)
    {
        return (Stopwatch.GetTimestamp() - startTimestamp) * 1000.0 / Stopwatch.Frequency;
    }

    private sealed class GatewayHttpTransformer : HttpTransformer
    {
        private readonly IUpstreamAuthProvider _upstreamAuthProvider;
        private readonly IAimdController _aimd;
        private readonly IGatewayTelemetry _telemetry;

        public GatewayHttpTransformer(
            IUpstreamAuthProvider upstreamAuthProvider,
            IAimdController aimd,
            IGatewayTelemetry telemetry)
        {
            _upstreamAuthProvider = upstreamAuthProvider;
            _aimd = aimd;
            _telemetry = telemetry;
        }

        public override async ValueTask TransformRequestAsync(
            HttpContext httpContext,
            HttpRequestMessage proxyRequest,
            string destinationPrefix,
            CancellationToken cancellationToken)
        {
            await base.TransformRequestAsync(httpContext, proxyRequest, destinationPrefix, cancellationToken);

            // Sanitizacao: remove Authorization de entrada e headers hop-by-hop
            proxyRequest.Headers.Remove("Authorization");
            proxyRequest.Headers.Remove("Proxy-Authorization");
            proxyRequest.Headers.Remove("Connection");
            proxyRequest.Headers.Remove("Keep-Alive");
            proxyRequest.Headers.Remove("Transfer-Encoding");
            proxyRequest.Headers.Host = null;

            // Garante propagacao de X-Correlation-Id (alem de traceparent copiado pelo YARP)
            if (!proxyRequest.Headers.Contains("X-Correlation-Id"))
            {
                var correlationId = Activity.Current?.TraceId.ToString() ?? httpContext.TraceIdentifier;
                proxyRequest.Headers.TryAddWithoutValidation("X-Correlation-Id", correlationId);
            }

            if (httpContext.Items[LaneItemKey] is LaneConfig lane)
            {
                _upstreamAuthProvider.ApplyOutboundAuth(proxyRequest, lane);
            }
        }

        public override async ValueTask<bool> TransformResponseAsync(
            HttpContext httpContext,
            HttpResponseMessage? proxyResponse,
            CancellationToken cancellationToken)
        {
            var shouldCopy = await base.TransformResponseAsync(httpContext, proxyResponse, cancellationToken);

            if (proxyResponse is not null && httpContext.Items[LaneItemKey] is LaneConfig lane)
            {
                var status = (int)proxyResponse.StatusCode;
                _aimd.RecordUpstreamStatus(status);

                if (proxyResponse.Headers.TryGetValues("X-RateLimit-Remaining", out var remValues))
                {
                    foreach (var val in remValues)
                    {
                        if (int.TryParse(val, out var parsedRem))
                        {
                            _telemetry.RecordUpstreamRateLimitRemaining(lane.Id, parsedRem);
                        }
                        break;
                    }
                }

                var decisionKind = httpContext.Items[DecisionItemKey] is QuotaDecision dec
                    ? dec.Kind
                    : QuotaDecisionKind.AllowedOwn;

                httpContext.Response.Headers["X-Gateway-Decision"] =
                    decisionKind == QuotaDecisionKind.ShadowWouldRateLimit
                        ? "would_rate_limit"
                        : "upstream_passthru";
            }

            return shouldCopy;
        }
    }
}
