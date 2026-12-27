using System.Diagnostics;
using Gateway.Application.Ports;
using Gateway.Domain.Models;
using Gateway.Infrastructure.Resilience;
using Microsoft.AspNetCore.Http.Features;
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
/// Transformer YARP singleton (zero alocacao por requisicao) com sanitizacao estrita de headers,
/// suporte a autenticacao outbound async por upstream e AIMD por upstream.
/// </summary>
public sealed class GatewayHttpTransformer : HttpTransformer
{
    public static readonly object LaneItemKey = new();
    public static readonly object UpstreamItemKey = new();
    public static readonly object IsShadowLaneItemKey = new();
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

        proxyRequest.Headers.Remove("X-Correlation-Id");
        if (httpContext.Items[CorrelationIdItemKey] is string correlationId)
        {
            proxyRequest.Headers.TryAddWithoutValidation("X-Correlation-Id", correlationId);
        }

        if (httpContext.Items[LaneItemKey] is LaneConfig lane)
        {
            var upstream = httpContext.Items[UpstreamItemKey] as UpstreamConfig;
            await _upstreamAuthProvider.ApplyOutboundAuthAsync(proxyRequest, lane, upstream, cancellationToken);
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
            var isShadowLane = ReferenceEquals(httpContext.Items[IsShadowLaneItemKey], BoxedTrue) ||
                               lane.EnforcementMode == EnforcementMode.Shadow;
            var isWouldRateLimit = ReferenceEquals(httpContext.Items[IsShadowDecisionItemKey], BoxedTrue);
            var upstreamId = httpContext.Items[UpstreamItemKey] is UpstreamConfig up
                ? up.Id
                : lane.UpstreamId ?? UpstreamConfig.DefaultUpstreamId;

            // Nunca alimenta AIMD com QUALQUER resposta de lane Shadow (mesmo AllowedOwn/AllowedBorrowed)
            if (!isShadowLane)
            {
                _aimd.RecordUpstreamStatus(upstreamId, (int)proxyResponse.StatusCode);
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

            httpContext.Response.Headers["X-Gateway-Decision"] = isWouldRateLimit
                ? "would_rate_limit"
                : "upstream_passthru";
        }

        return shouldCopy;
    }
}

/// <summary>
/// Endpoint catch-all transparente que valida JWT (async), resolve lane e upstream,
/// aplica controle de TPS/prioridade/fair-share, circuit breaker 5xx por upstream
/// e bulkhead de sockets separado por prioridade via YARP IHttpForwarder.
/// </summary>
[ApiController]
public sealed class GatewayProxyController : ControllerBase
{
    private const int MaxCorrelationIdLength = 64;

    private readonly ITokenValidator _tokenValidator;
    private readonly ISnapshotProvider _snapshotProvider;
    private readonly IRateLimiter _rateLimiter;
    private readonly IGatewayTelemetry _telemetry;
    private readonly IHttpForwarder _forwarder;
    private readonly HttpMessageInvoker _upstreamInvoker;
    private readonly GatewayHttpTransformer _sharedTransformer;
    private readonly PriorityWaitQueue? _priorityQueue;
    private readonly PriorityBulkheadInvoker? _bulkheadInvoker;
    private readonly UpstreamCircuitBreakerRegistry? _upstreamCircuitBreakers;
    private readonly string _upstreamBaseUrl;
    private readonly TimeSpan _totalTimeout;
    private readonly ForwarderRequestConfig _forwarderConfig;

    public GatewayProxyController(
        ITokenValidator tokenValidator,
        ISnapshotProvider snapshotProvider,
        IRateLimiter rateLimiter,
        IGatewayTelemetry telemetry,
        IHttpForwarder forwarder,
        HttpMessageInvoker upstreamInvoker,
        GatewayHttpTransformer sharedTransformer,
        GatewayProxyOptions options,
        PriorityWaitQueue? priorityQueue = null,
        PriorityBulkheadInvoker? bulkheadInvoker = null,
        UpstreamCircuitBreakerRegistry? upstreamCircuitBreakers = null)
    {
        _tokenValidator = tokenValidator;
        _snapshotProvider = snapshotProvider;
        _rateLimiter = rateLimiter;
        _telemetry = telemetry;
        _forwarder = forwarder;
        _upstreamInvoker = upstreamInvoker;
        _sharedTransformer = sharedTransformer;
        _priorityQueue = priorityQueue;
        _bulkheadInvoker = bulkheadInvoker;
        _upstreamCircuitBreakers = upstreamCircuitBreakers;
        _upstreamBaseUrl = options.UpstreamBaseUrl;
        _totalTimeout = TimeSpan.FromSeconds(Math.Clamp(options.TotalTimeoutSeconds, 1, 120));
        _forwarderConfig = new ForwarderRequestConfig { ActivityTimeout = _totalTimeout };
    }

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

        var rawTarget = HttpContext.Features.Get<IHttpRequestFeature>()?.RawTarget;
        if (HasUnsafePathSyntax(pathValue, Request.PathBase.Value, rawTarget))
        {
            Response.StatusCode = StatusCodes.Status400BadRequest;
            _telemetry.RecordRequest("invalid_path", 400, "invalid_path", GetElapsedMs(reqStart));
            return;
        }

        if (IsOperationalPath(pathValue))
        {
            Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
            _telemetry.RecordRequest("operational", 405, "operational_blocked", GetElapsedMs(reqStart));
            return;
        }

        // 1. Autenticacao local assincrona via JWT + cache JWKS (sem sync-over-async)
        var authHeader = Request.Headers.Authorization.ToString();
        var authOutcome = await _tokenValidator.ValidateBearerHeaderAsync(authHeader, HttpContext.RequestAborted);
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

        // 3. Resolucao deterministica de lane
        var matchResult = snapshot.RouteMatcher.MatchDetailed(Request.Method.AsSpan(), pathValue.AsSpan());
        if (matchResult.IsMethodNotAllowed)
        {
            Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
            _telemetry.RecordRequest(matchResult.Lane.Id, 405, "method_not_allowed", GetElapsedMs(reqStart));
            return;
        }

        var lane = matchResult.Lane;
        var upstream = snapshot.ResolveUpstream(lane);
        var upstreamId = upstream?.Id ?? lane.UpstreamId ?? UpstreamConfig.DefaultUpstreamId;
        var targetBaseUrl = upstream?.BaseUrl ?? _upstreamBaseUrl;

        // 4. Kill-switch operacional
        if (!lane.Enabled)
        {
            Response.Headers["X-Gateway-Decision"] = "lane_disabled";
            Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            _telemetry.RecordRequest(lane.Id, 503, "lane_disabled", GetElapsedMs(reqStart));
            return;
        }

        // 5. Autorizacao por allowedClientIds da lane
        if (!lane.IsClientAuthorized(authOutcome.ClientId))
        {
            _telemetry.RecordAuthFailure("lane_forbidden");
            Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }

        // 6. Circuit breaker 5xx por upstream (fail-fast antes de consumir TPS)
        var isUpstreamProbe = false;
        if (_upstreamCircuitBreakers is not null &&
            !_upstreamCircuitBreakers.TryEnter(upstreamId, out isUpstreamProbe))
        {
            Response.Headers["X-Gateway-Decision"] = "upstream_circuit_open";
            Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            _telemetry.RecordRequest(lane.Id, 503, "upstream_circuit_open", GetElapsedMs(reqStart));
            return;
        }

        var upstreamCbSettled = false;
        try
        {
            // 7. Admissao de TPS (com fair-share por clientId e micro-fila opcional)
            var decision = await _rateLimiter.TryAcquireAsync(snapshot, lane, HttpContext.RequestAborted, authOutcome.ClientId);
            if (!decision.IsAllowed &&
                decision.Kind != QuotaDecisionKind.DeniedLaneDisabled &&
                decision.Kind != QuotaDecisionKind.DeniedClientQuota &&
                _priorityQueue is { IsEnabled: true } &&
                !HttpContext.RequestAborted.IsCancellationRequested)
            {
                var waitResult = await _priorityQueue.WaitForTurnAsync(
                    lane.Priority,
                    decision.RetryAfterMs,
                    HttpContext.RequestAborted,
                    lane.Id);

                if (waitResult.QueueFull)
                {
                    WriteRateLimitHeaders(decision, "rate_limited_queue_full");
                    Response.StatusCode = StatusCodes.Status429TooManyRequests;
                    _telemetry.RecordRequest(lane.Id, 429, "rate_limited_queue_full", GetElapsedMs(reqStart));
                    return;
                }

                if (waitResult.AcquiredSlot)
                {
                    decision = await _rateLimiter.TryAcquireAsync(snapshot, lane, HttpContext.RequestAborted, authOutcome.ClientId);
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

                WriteRateLimitHeaders(decision, decision.DecisionHeaderValue);
                Response.StatusCode = StatusCodes.Status429TooManyRequests;
                _telemetry.RecordRequest(lane.Id, 429, decision.DecisionHeaderValue, GetElapsedMs(reqStart));
                return;
            }

            // 8. Proxy de fluxo bruto via YARP IHttpForwarder (bulkhead por prioridade + timeout wall-clock)
            var upstreamStart = Stopwatch.GetTimestamp();
            HttpContext.Items[GatewayHttpTransformer.LaneItemKey] = lane;
            HttpContext.Items[GatewayHttpTransformer.UpstreamItemKey] = upstream;
            HttpContext.Items[GatewayHttpTransformer.IsShadowLaneItemKey] =
                lane.EnforcementMode == EnforcementMode.Shadow
                    ? GatewayHttpTransformer.BoxedTrue
                    : GatewayHttpTransformer.BoxedFalse;
            HttpContext.Items[GatewayHttpTransformer.IsShadowDecisionItemKey] =
                decision.Kind == QuotaDecisionKind.ShadowWouldRateLimit
                    ? GatewayHttpTransformer.BoxedTrue
                    : GatewayHttpTransformer.BoxedFalse;

            var invoker = _bulkheadInvoker?.GetInvoker(lane, upstream) ?? _upstreamInvoker;
            // Invariant: YARP IHttpForwarder reads HttpContext.RequestAborted for cancellation rather than accepting a CT parameter.
            // Temporarily swap it to enforce a hard wall-clock timeout and always restore originalAborted in finally.
            var originalAborted = HttpContext.RequestAborted;
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(originalAborted);
            timeoutCts.CancelAfter(_totalTimeout);
            HttpContext.RequestAborted = timeoutCts.Token;

            ForwarderError error;
            try
            {
                error = await _forwarder.SendAsync(HttpContext, targetBaseUrl, invoker, _forwarderConfig, _sharedTransformer);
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

                if (_upstreamCircuitBreakers is not null && status >= 500)
                {
                    _upstreamCircuitBreakers.RecordTransportFailure(upstreamId, isUpstreamProbe);
                    upstreamCbSettled = true;
                }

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
            if (_upstreamCircuitBreakers is not null)
            {
                _upstreamCircuitBreakers.RecordStatus(upstreamId, finalStatus, isUpstreamProbe);
                upstreamCbSettled = true;
            }

            _telemetry.RecordUpstreamDuration(lane.Id, finalStatus, upstreamMs);
            _telemetry.RecordRequest(lane.Id, finalStatus, decision.DecisionHeaderValue, GetElapsedMs(reqStart));
        }
        finally
        {
            if (isUpstreamProbe && !upstreamCbSettled && _upstreamCircuitBreakers is not null)
            {
                _upstreamCircuitBreakers.ReleaseProbe(upstreamId);
            }
        }
    }

    private void WriteRateLimitHeaders(QuotaDecision decision, string decisionHeader)
    {
        Response.Headers["Retry-After"] = decision.RetryAfterSeconds.ToString();
        if (decision.RetryAfterMs > 0)
        {
            Response.Headers["X-Retry-After-Ms"] = decision.RetryAfterMs.ToString();
        }
        Response.Headers["X-RateLimit-Remaining"] = "0";
        Response.Headers["X-Gateway-Decision"] = decisionHeader;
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

    public static bool HasUnsafePathSyntax(string path, string? pathBase = null, string? rawTarget = null)
    {
        if (string.IsNullOrEmpty(path))
            return true;

        if (ContainsUnsafePathSegment(path))
            return true;

        if (!string.IsNullOrEmpty(rawTarget))
        {
            var queryIdx = rawTarget.IndexOf('?');
            var targetPath = queryIdx >= 0 ? rawTarget[..queryIdx] : rawTarget;
            if (ContainsUnsafePathSegment(targetPath) ||
                targetPath.Contains("%2e", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return !string.IsNullOrEmpty(pathBase) && pathBase.Contains("//", StringComparison.Ordinal);
    }

    private static bool ContainsUnsafePathSegment(string value) =>
        value.Contains("//", StringComparison.Ordinal) ||
        value.Contains("/./", StringComparison.Ordinal) ||
        value.Contains("/../", StringComparison.Ordinal) ||
        value.EndsWith("/.", StringComparison.Ordinal) ||
        value.EndsWith("/..", StringComparison.Ordinal) ||
        value.Contains(';') ||
        value.Contains("%2f", StringComparison.OrdinalIgnoreCase) ||
        value.Contains("%5c", StringComparison.OrdinalIgnoreCase) ||
        value.Contains('\\');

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

    private static double GetElapsedMs(long startTimestamp) =>
        (Stopwatch.GetTimestamp() - startTimestamp) * 1000.0 / Stopwatch.Frequency;
}
