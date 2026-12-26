using System.Diagnostics;
using Gateway.Application.Ports;
using Gateway.Domain.Models;
using Gateway.Infrastructure.Resilience;
using Microsoft.AspNetCore.Mvc;
using Yarp.ReverseProxy.Forwarder;

namespace Gateway.Api.Controllers;

/// <summary>
/// Opcoes do proxy HTTP para sanitizacao de headers e timeout total (wall-clock).
/// </summary>
public sealed record GatewayProxyOptions(
    string UpstreamBaseUrl,
    bool AllowSimulateHeaders = false,
    int TotalTimeoutSeconds = 30);

/// <summary>
/// Transformer YARP singleton (zero alocacao por requisicao) com sanitizacao estrita de headers.
/// </summary>
public sealed class GatewayHttpTransformer : HttpTransformer
{
    public static readonly object LaneItemKey = new();
    public static readonly object IsShadowDecisionItemKey = new();
    public static readonly object CorrelationIdItemKey = new();
    public static readonly object BoxedTrue = true;
    public static readonly object BoxedFalse = false;

    private readonly IUpstreamAuthProvider _upstreamAuthProvider;
    private readonly IAimdController _aimd;
    private readonly IGatewayTelemetry _telemetry;
    private readonly bool _allowSimulateHeaders;

    public GatewayHttpTransformer(
        IUpstreamAuthProvider upstreamAuthProvider,
        IAimdController aimd,
        IGatewayTelemetry telemetry,
        bool allowSimulateHeaders = false)
    {
        _upstreamAuthProvider = upstreamAuthProvider;
        _aimd = aimd;
        _telemetry = telemetry;
        _allowSimulateHeaders = allowSimulateHeaders;
    }

    public override async ValueTask TransformRequestAsync(
        HttpContext httpContext,
        HttpRequestMessage proxyRequest,
        string destinationPrefix,
        CancellationToken cancellationToken)
    {
        await base.TransformRequestAsync(httpContext, proxyRequest, destinationPrefix, cancellationToken);

        // Sanitizacao: remove Authorization de entrada, Cookies, X-Forwarded-* e headers hop-by-hop
        proxyRequest.Headers.Remove("Authorization");
        proxyRequest.Headers.Remove("Proxy-Authorization");
        proxyRequest.Headers.Remove("Connection");
        proxyRequest.Headers.Remove("Keep-Alive");
        proxyRequest.Headers.Remove("Transfer-Encoding");
        proxyRequest.Headers.Remove("Cookie");
        proxyRequest.Headers.Remove("Forwarded");
        proxyRequest.Headers.Remove("X-Forwarded-For");
        proxyRequest.Headers.Remove("X-Forwarded-Host");
        proxyRequest.Headers.Remove("X-Forwarded-Proto");
        proxyRequest.Headers.Host = null;

        if (!_allowSimulateHeaders)
        {
            proxyRequest.Headers.Remove("X-Simulate-Status");
            proxyRequest.Headers.Remove("X-Simulate-Delay-Ms");
        }

        // Propaga X-Correlation-Id ja validado
        proxyRequest.Headers.Remove("X-Correlation-Id");
        if (httpContext.Items[CorrelationIdItemKey] is string correlationId)
        {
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

        httpContext.Response.Headers.Remove("Set-Cookie");
        httpContext.Response.Headers.Remove("Server");

        if (proxyResponse is not null && httpContext.Items[LaneItemKey] is LaneConfig lane)
        {
            var isShadow = ReferenceEquals(httpContext.Items[IsShadowDecisionItemKey], BoxedTrue);

            // Nunca alimenta o AIMD global com respostas de requisicoes em modo Shadow
            // para evitar que trafego dry-run degrade o teto efetivo das lanes Enforce.
            if (!isShadow)
            {
                _aimd.RecordUpstreamStatus((int)proxyResponse.StatusCode);
            }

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

            httpContext.Response.Headers["X-Gateway-Decision"] = isShadow
                ? "would_rate_limit"
                : "upstream_passthru";
        }

        return shouldCopy;
    }
}

/// <summary>
/// Endpoint catch-all transparente que valida JWT, resolve a lane por longest-prefix,
/// aplica controle de TPS/prioridade e encaminha o payload bruto via YARP IHttpForwarder.
/// </summary>
[ApiController]
public sealed class GatewayProxyController : ControllerBase
{
    private const int MaxCorrelationIdLength = 64;

    private static readonly ForwarderRequestConfig ForwarderConfig = new()
    {
        ActivityTimeout = TimeSpan.FromSeconds(30)
    };

    private readonly ITokenValidator _tokenValidator;
    private readonly ISnapshotProvider _snapshotProvider;
    private readonly IRateLimiter _rateLimiter;
    private readonly IGatewayTelemetry _telemetry;
    private readonly IHttpForwarder _forwarder;
    private readonly HttpMessageInvoker _upstreamInvoker;
    private readonly GatewayHttpTransformer _sharedTransformer;
    private readonly PriorityWaitQueue? _priorityQueue;
    private readonly string _upstreamBaseUrl;
    private readonly TimeSpan _totalTimeout;

    public GatewayProxyController(
        ITokenValidator tokenValidator,
        ISnapshotProvider snapshotProvider,
        IRateLimiter rateLimiter,
        IGatewayTelemetry telemetry,
        IHttpForwarder forwarder,
        HttpMessageInvoker upstreamInvoker,
        GatewayHttpTransformer sharedTransformer,
        GatewayProxyOptions options,
        PriorityWaitQueue? priorityQueue = null)
    {
        _tokenValidator = tokenValidator;
        _snapshotProvider = snapshotProvider;
        _rateLimiter = rateLimiter;
        _telemetry = telemetry;
        _forwarder = forwarder;
        _upstreamInvoker = upstreamInvoker;
        _sharedTransformer = sharedTransformer;
        _priorityQueue = priorityQueue;
        _upstreamBaseUrl = options.UpstreamBaseUrl;
        _totalTimeout = TimeSpan.FromSeconds(Math.Clamp(options.TotalTimeoutSeconds, 1, 120));
    }

    /// <summary>
    /// Encaminha qualquer metodo HTTP e path dinamico ao fornecedor respeitando cota de 25 TPS e prioridade.
    /// </summary>
    [Route("{**catchAll}")]
    [AcceptVerbs("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status401Unauthorized)]
    [ProducesResponseType(StatusCodes.Status403Forbidden)]
    [ProducesResponseType(StatusCodes.Status405MethodNotAllowed)]
    [ProducesResponseType(StatusCodes.Status429TooManyRequests)]
    [ProducesResponseType(StatusCodes.Status502BadGateway)]
    [ProducesResponseType(StatusCodes.Status503ServiceUnavailable)]
    [ProducesResponseType(StatusCodes.Status504GatewayTimeout)]
    public async Task ForwardAsync()
    {
        var reqStart = Stopwatch.GetTimestamp();
        var pathValue = Request.Path.Value ?? "/";

        var correlationId = ResolveSafeCorrelationId();
        HttpContext.Items[GatewayHttpTransformer.CorrelationIdItemKey] = correlationId;
        Response.Headers["X-Correlation-Id"] = correlationId;

        // Rejeita paths nao-canonicos (barras duplas, traversal ou separators codificados)
        if (HasUnsafePathSyntax(pathValue, Request.PathBase.Value))
        {
            Response.StatusCode = StatusCodes.Status400BadRequest;
            _telemetry.RecordRequest("invalid_path", 400, "invalid_path", GetElapsedMs(reqStart));
            return;
        }

        // Rotas operacionais ficam explicitamente fora do catch-all e do limitador de TPS
        if (IsOperationalPath(pathValue))
        {
            Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
            _telemetry.RecordRequest("operational", 405, "operational_blocked", GetElapsedMs(reqStart));
            return;
        }

        // 1. Autenticacao local via JWT + cache JWKS (antes de consumir cota de TPS)
        var authHeader = Request.Headers.Authorization.ToString();
        var authOutcome = _tokenValidator.ValidateBearerHeader(authHeader.AsSpan());
        if (!authOutcome.IsValid)
        {
            if (string.Equals(authOutcome.FailureReason, "jwks_not_loaded", StringComparison.Ordinal))
            {
                Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
                _telemetry.RecordRequest("uninitialized", 503, "jwks_not_loaded", GetElapsedMs(reqStart));
                return;
            }

            _telemetry.RecordAuthFailure(authOutcome.FailureReason ?? "unauthorized");
            Response.StatusCode = StatusCodes.Status401Unauthorized;
            return;
        }

        // 2. Snapshot imutavel em memoria (Volatile.Read)
        var snapshot = _snapshotProvider.GetCurrentSnapshot();
        if (snapshot is null)
        {
            Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            _telemetry.RecordRequest("uninitialized", 503, "snapshot_not_loaded", GetElapsedMs(reqStart));
            return;
        }

        // 3. Resolucao deterministica de lane (method + longest-prefix; 405 se prefixo casar com verbo nao mapeado)
        var matchResult = snapshot.RouteMatcher.MatchDetailed(Request.Method.AsSpan(), pathValue.AsSpan());
        if (matchResult.IsMethodNotAllowed)
        {
            Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
            _telemetry.RecordRequest(matchResult.Lane.Id, 405, "method_not_allowed", GetElapsedMs(reqStart));
            return;
        }

        var lane = matchResult.Lane;

        // 4. Kill-switch operacional (antes de autorizacao e admissao de TPS, alinhado com docs/architecture.md)
        if (!lane.Enabled)
        {
            Response.Headers["X-Gateway-Decision"] = "lane_disabled";
            Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            _telemetry.RecordRequest(lane.Id, 503, "lane_disabled", GetElapsedMs(reqStart));
            return;
        }

        // 5. Autorizacao opcional por allowedClientIds da lane
        if (!lane.IsClientAuthorized(authOutcome.ClientId))
        {
            _telemetry.RecordAuthFailure("lane_forbidden");
            Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        // 6. Admissao de TPS (Redis Lua ou fallback circular lock-free) com micro-fila por prioridade opcional
        var decision = await _rateLimiter.TryAcquireAsync(snapshot, lane, HttpContext.RequestAborted);
        if (!decision.IsAllowed &&
            decision.Kind != QuotaDecisionKind.DeniedLaneDisabled &&
            _priorityQueue is { IsEnabled: true } &&
            !HttpContext.RequestAborted.IsCancellationRequested)
        {
            var waitResult = await _priorityQueue.WaitForTurnAsync(
                lane.Priority,
                decision.RetryAfterMs,
                HttpContext.RequestAborted);

            if (waitResult.QueueFull)
            {
                Response.Headers["Retry-After"] = decision.RetryAfterSeconds.ToString();
                if (decision.RetryAfterMs > 0)
                {
                    Response.Headers["X-Retry-After-Ms"] = decision.RetryAfterMs.ToString();
                }
                Response.Headers["X-RateLimit-Remaining"] = "0";
                Response.Headers["X-Gateway-Decision"] = "rate_limited_queue_full";
                Response.StatusCode = StatusCodes.Status429TooManyRequests;
                _telemetry.RecordRequest(lane.Id, 429, "rate_limited_queue_full", GetElapsedMs(reqStart));
                return;
            }

            if (waitResult.AcquiredSlot)
            {
                decision = await _rateLimiter.TryAcquireAsync(snapshot, lane, HttpContext.RequestAborted);
            }
        }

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
            if (decision.RetryAfterMs > 0)
            {
                Response.Headers["X-Retry-After-Ms"] = decision.RetryAfterMs.ToString();
            }
            Response.Headers["X-RateLimit-Remaining"] = "0";
            Response.Headers["X-Gateway-Decision"] = decision.DecisionHeaderValue;
            Response.StatusCode = StatusCodes.Status429TooManyRequests;
            _telemetry.RecordRequest(lane.Id, 429, decision.DecisionHeaderValue, GetElapsedMs(reqStart));
            return;
        }

        // 7. Proxy de fluxo bruto via YARP IHttpForwarder (transformer singleton + timeout wall-clock)
        var upstreamStart = Stopwatch.GetTimestamp();
        HttpContext.Items[GatewayHttpTransformer.LaneItemKey] = lane;
        HttpContext.Items[GatewayHttpTransformer.IsShadowDecisionItemKey] =
            decision.Kind == QuotaDecisionKind.ShadowWouldRateLimit
                ? GatewayHttpTransformer.BoxedTrue
                : GatewayHttpTransformer.BoxedFalse;

        var originalAborted = HttpContext.RequestAborted;
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(originalAborted);
        timeoutCts.CancelAfter(_totalTimeout);
        HttpContext.RequestAborted = timeoutCts.Token;

        ForwarderError error;
        try
        {
            error = await _forwarder.SendAsync(HttpContext, _upstreamBaseUrl, _upstreamInvoker, ForwarderConfig, _sharedTransformer);
        }
        finally
        {
            HttpContext.RequestAborted = originalAborted;
        }
        var upstreamMs = GetElapsedMs(upstreamStart);

        if (error != ForwarderError.None)
        {
            var timedOut = error == ForwarderError.RequestTimedOut ||
                           (timeoutCts.IsCancellationRequested && !originalAborted.IsCancellationRequested);
            var status = timedOut
                ? StatusCodes.Status504GatewayTimeout
                : originalAborted.IsCancellationRequested
                    ? 499
                    : StatusCodes.Status502BadGateway;

            _telemetry.RecordUpstreamDuration(lane.Id, status, upstreamMs);
            _telemetry.RecordRequest(lane.Id, status, "upstream_error", GetElapsedMs(reqStart));

            if (!originalAborted.IsCancellationRequested && !Response.HasStarted)
            {
                Response.StatusCode = status;
            }
            return;
        }

        if (!Response.Headers.ContainsKey("X-RateLimit-Remaining") && decision.RemainingInWindow >= 0)
        {
            Response.Headers["X-RateLimit-Remaining"] = decision.RemainingInWindow.ToString();
        }

        var finalStatus = Response.StatusCode;
        _telemetry.RecordUpstreamDuration(lane.Id, finalStatus, upstreamMs);
        _telemetry.RecordRequest(lane.Id, finalStatus, decision.DecisionHeaderValue, GetElapsedMs(reqStart));
    }

    private string ResolveSafeCorrelationId()
    {
        if (Request.Headers.TryGetValue("X-Correlation-Id", out var values))
        {
            var raw = values.ToString().Trim();
            if (raw.Length is > 0 and <= MaxCorrelationIdLength && IsValidCorrelationId(raw.AsSpan()))
            {
                return raw;
            }
        }

        return Activity.Current?.TraceId.ToString() ?? HttpContext.TraceIdentifier;
    }

    private static bool IsValidCorrelationId(ReadOnlySpan<char> value)
    {
        foreach (var ch in value)
        {
            if (!((ch is >= 'a' and <= 'z') ||
                  (ch is >= 'A' and <= 'Z') ||
                  (ch is >= '0' and <= '9') ||
                  ch is '-' or '_' or '.'))
            {
                return false;
            }
        }
        return true;
    }

    public static bool HasUnsafePathSyntax(string path, string? pathBase = null)
    {
        if (string.IsNullOrEmpty(path))
            return true;

        if (path.Contains("//", StringComparison.Ordinal) ||
            path.Contains("/./", StringComparison.Ordinal) ||
            path.Contains("/../", StringComparison.Ordinal) ||
            path.Contains(';') ||
            path.Contains("%2f", StringComparison.OrdinalIgnoreCase) ||
            path.Contains("%5c", StringComparison.OrdinalIgnoreCase) ||
            path.Contains('\\'))
        {
            return true;
        }

        return !string.IsNullOrEmpty(pathBase) && pathBase.Contains("//", StringComparison.Ordinal);
    }

    public static bool IsOperationalPath(string path) =>
        IsSegmentPrefixMatch(path, "/health") ||
        IsSegmentPrefixMatch(path, "/_internal") ||
        IsSegmentPrefixMatch(path, "/metrics") ||
        IsSegmentPrefixMatch(path, "/swagger");

    private static bool IsSegmentPrefixMatch(string path, string prefix)
    {
        if (!path.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
            return false;

        return path.Length == prefix.Length || path[prefix.Length] == '/';
    }

    private static double GetElapsedMs(long startTimestamp)
    {
        return (Stopwatch.GetTimestamp() - startTimestamp) * 1000.0 / Stopwatch.Frequency;
    }
}
