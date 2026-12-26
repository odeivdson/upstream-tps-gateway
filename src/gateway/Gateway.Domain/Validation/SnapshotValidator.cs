using System.Text.RegularExpressions;
using Gateway.Domain.Models;
using Gateway.Domain.Routing;

namespace Gateway.Domain.Validation;

/// <summary>
/// Entrada bruta deserializada do documento de configuracao no MongoDB
/// antes da validacao rigorosa pelo dominio.
/// </summary>
public sealed record RawGatewayConfig(
    long ConfigVersion,
    string ConfigHash,
    int GlobalMaxTps,
    int SafetyMarginTps,
    IReadOnlyList<RawLaneConfig> Lanes,
    long? PreviousConfigVersion = null,
    string? UpdatedBy = null,
    string? UpdatedAt = null,
    IReadOnlyList<RawUpstreamConfig>? Upstreams = null);

public sealed record RawUpstreamConfig(
    string Id,
    string BaseUrl,
    int GlobalMaxTps,
    int SafetyMarginTps = 0,
    string? AuthProfile = null,
    int MaxConnectionsHighPriority = 50,
    int MaxConnectionsNormalPriority = 150);

public sealed record RawLaneConfig(
    string Id,
    int BaseTps,
    int Priority,
    bool Enabled,
    string EnforcementMode,
    IReadOnlyList<string>? AllowedClientIds,
    IReadOnlyList<RawRouteRule>? Routes,
    string? UpstreamId = null,
    int? MaxTpsPerClient = null);

public sealed record RawRouteRule(
    string Method,
    string PathPrefix);

public sealed record SnapshotValidationResult(
    bool IsValid,
    GatewaySnapshot? Snapshot,
    string? ErrorMessage)
{
    public static SnapshotValidationResult Success(GatewaySnapshot snapshot) =>
        new(true, snapshot, null);

    public static SnapshotValidationResult Failure(string error) =>
        new(false, null, error);
}

/// <summary>
/// Valida invariantes criticas de configuracao antes da publicacao atomica do snapshot.
/// Rejeita qualquer configuracao inconsistente preservando o snapshot anterior ativo.
/// </summary>
public static partial class SnapshotValidator
{
    private const int MaxConnectionsPerPool = 2000;

    [GeneratedRegex("^[a-zA-Z0-9._-]+$")]
    private static partial Regex SafeIdPattern();

    public static SnapshotValidationResult ValidateAndBuild(
        RawGatewayConfig? raw,
        DateTimeOffset loadedAtUtc,
        bool requireHttpsUpstreams = false,
        IReadOnlySet<string>? allowedUpstreamHosts = null)
    {
        if (raw is null)
            return SnapshotValidationResult.Failure("Configuration document is null.");

        if (raw.ConfigVersion <= 0)
            return SnapshotValidationResult.Failure($"Invalid configVersion: {raw.ConfigVersion}. Must be > 0.");

        if (raw.GlobalMaxTps <= 0)
            return SnapshotValidationResult.Failure($"Invalid globalMaxTps: {raw.GlobalMaxTps}. Must be > 0.");

        if (raw.SafetyMarginTps < 0 || raw.SafetyMarginTps >= raw.GlobalMaxTps)
            return SnapshotValidationResult.Failure(
                $"Invalid safetyMarginTps: {raw.SafetyMarginTps}. Must be >= 0 and < globalMaxTps ({raw.GlobalMaxTps}).");

        if (raw.Lanes is null || raw.Lanes.Count == 0)
            return SnapshotValidationResult.Failure("Lanes collection cannot be empty.");

        var builtUpstreams = new List<UpstreamConfig>();
        var upstreamsById = new Dictionary<string, UpstreamConfig>(StringComparer.OrdinalIgnoreCase);
        if (raw.Upstreams is { Count: > 0 })
        {
            foreach (var rawUp in raw.Upstreams)
            {
                if (string.IsNullOrWhiteSpace(rawUp.Id))
                    return SnapshotValidationResult.Failure("Upstream id cannot be null or whitespace.");

                var upId = rawUp.Id.Trim();
                if (!SafeIdPattern().IsMatch(upId))
                    return SnapshotValidationResult.Failure($"Upstream id '{upId}' contains invalid characters. Allowed: [a-zA-Z0-9._-].");

                if (upstreamsById.ContainsKey(upId))
                    return SnapshotValidationResult.Failure($"Duplicate upstream id detected: '{upId}'.");

                if (!Uri.TryCreate(rawUp.BaseUrl, UriKind.Absolute, out var baseUri) ||
                    (baseUri.Scheme != Uri.UriSchemeHttp && baseUri.Scheme != Uri.UriSchemeHttps) ||
                    !string.IsNullOrEmpty(baseUri.UserInfo) ||
                    !string.IsNullOrEmpty(baseUri.Fragment) ||
                    !string.IsNullOrEmpty(baseUri.Query))
                {
                    return SnapshotValidationResult.Failure($"Upstream '{upId}' has invalid baseUrl: '{rawUp.BaseUrl}'.");
                }

                if (requireHttpsUpstreams && baseUri.Scheme != Uri.UriSchemeHttps)
                    return SnapshotValidationResult.Failure($"Upstream '{upId}' must use HTTPS outside Development.");

                if (allowedUpstreamHosts is { Count: > 0 } && !allowedUpstreamHosts.Contains(baseUri.Host))
                    return SnapshotValidationResult.Failure($"Upstream '{upId}' host '{baseUri.Host}' is not in UPSTREAM_ALLOWED_HOSTS.");

                if (System.Net.IPAddress.TryParse(baseUri.Host, out var ip) && IsDisallowedLiteralIp(ip))
                    return SnapshotValidationResult.Failure($"Upstream '{upId}' targets a disallowed IP address: '{baseUri.Host}'.");

                if (rawUp.GlobalMaxTps <= 0)
                    return SnapshotValidationResult.Failure($"Upstream '{upId}' has invalid globalMaxTps: {rawUp.GlobalMaxTps}. Must be > 0.");

                if (rawUp.SafetyMarginTps < 0 || rawUp.SafetyMarginTps >= rawUp.GlobalMaxTps)
                    return SnapshotValidationResult.Failure(
                        $"Upstream '{upId}' has invalid safetyMarginTps: {rawUp.SafetyMarginTps}. Must be >= 0 and < globalMaxTps ({rawUp.GlobalMaxTps}).");

                if (rawUp.MaxConnectionsHighPriority is <= 0 or > MaxConnectionsPerPool ||
                    rawUp.MaxConnectionsNormalPriority is <= 0 or > MaxConnectionsPerPool)
                {
                    return SnapshotValidationResult.Failure($"Upstream '{upId}' connection limits must be between 1 and {MaxConnectionsPerPool}.");
                }

                var builtUp = new UpstreamConfig(
                    upId,
                    rawUp.BaseUrl.TrimEnd('/'),
                    rawUp.GlobalMaxTps,
                    rawUp.SafetyMarginTps,
                    string.IsNullOrWhiteSpace(rawUp.AuthProfile) ? "default" : rawUp.AuthProfile.Trim(),
                    rawUp.MaxConnectionsHighPriority,
                    rawUp.MaxConnectionsNormalPriority);
                builtUpstreams.Add(builtUp);
                upstreamsById[upId] = builtUp;
            }
        }

        var laneIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var seenRoutes = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var builtLanes = new List<LaneConfig>(raw.Lanes.Count);
        var routePairs = new List<(RouteRule Rule, LaneConfig Lane)>();
        var sumBaseTpsByUpstream = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);

        var sumBaseTps = 0;
        RawLaneConfig? rawDefault = null;
        var minOtherPriority = int.MaxValue;
        var maxOtherPriority = int.MinValue;

        foreach (var rawLane in raw.Lanes)
        {
            if (string.IsNullOrWhiteSpace(rawLane.Id))
                return SnapshotValidationResult.Failure("Lane id cannot be null or whitespace.");

            var laneId = rawLane.Id.Trim();
            if (!SafeIdPattern().IsMatch(laneId))
                return SnapshotValidationResult.Failure($"Lane id '{laneId}' contains invalid characters. Allowed: [a-zA-Z0-9._-].");

            if (!laneIds.Add(laneId))
                return SnapshotValidationResult.Failure($"Duplicate lane id detected: '{laneId}'.");

            if (rawLane.BaseTps < 0)
                return SnapshotValidationResult.Failure($"Lane '{laneId}' has negative baseTps: {rawLane.BaseTps}.");

            if (rawLane.Priority <= 0)
                return SnapshotValidationResult.Failure($"Lane '{laneId}' has invalid priority: {rawLane.Priority}. Must be > 0.");

            if (!TryParseEnforcementMode(rawLane.EnforcementMode, out var enforcementMode))
                return SnapshotValidationResult.Failure(
                    $"Lane '{laneId}' has invalid enforcementMode: '{rawLane.EnforcementMode}'. Expected 'enforce' or 'shadow'.");

            var upstreamId = string.IsNullOrWhiteSpace(rawLane.UpstreamId)
                ? UpstreamConfig.DefaultUpstreamId
                : rawLane.UpstreamId.Trim();

            var upstreamMax = raw.GlobalMaxTps - raw.SafetyMarginTps;
            if (upstreamsById.Count > 0)
            {
                if (!upstreamsById.TryGetValue(upstreamId, out var targetUpstream))
                    return SnapshotValidationResult.Failure($"Lane '{laneId}' references unknown upstreamId '{upstreamId}'.");
                upstreamMax = targetUpstream.GlobalMaxTps - targetUpstream.SafetyMarginTps;
            }

            if (rawLane.MaxTpsPerClient.HasValue)
            {
                if (rawLane.MaxTpsPerClient.Value <= 0 || rawLane.MaxTpsPerClient.Value > upstreamMax)
                    return SnapshotValidationResult.Failure(
                        $"Lane '{laneId}' has invalid maxTpsPerClient: {rawLane.MaxTpsPerClient.Value}. Must be > 0 and <= {upstreamMax}.");
            }

            sumBaseTps += rawLane.BaseTps;
            sumBaseTpsByUpstream[upstreamId] = sumBaseTpsByUpstream.TryGetValue(upstreamId, out var acc)
                ? acc + rawLane.BaseTps
                : rawLane.BaseTps;

            var isDefault = string.Equals(laneId, LaneConfig.DefaultLaneId, StringComparison.OrdinalIgnoreCase);
            if (isDefault)
            {
                rawDefault = rawLane;
            }
            else
            {
                if (rawLane.Priority < minOtherPriority) minOtherPriority = rawLane.Priority;
                if (rawLane.Priority > maxOtherPriority) maxOtherPriority = rawLane.Priority;
            }

            var allowedClients = new HashSet<string>(
                (rawLane.AllowedClientIds ?? Array.Empty<string>())
                    .Where(c => !string.IsNullOrWhiteSpace(c))
                    .Select(c => c.Trim()),
                StringComparer.Ordinal);

            var laneRoutes = new List<RouteRule>();
            if (rawLane.Routes is not null)
            {
                if (isDefault && rawLane.Routes.Count > 0)
                    return SnapshotValidationResult.Failure("The 'default' lane cannot declare explicit routes.");

                foreach (var rawRoute in rawLane.Routes)
                {
                    var normalizedMethod = RouteMatcher.NormalizeMethod(rawRoute.Method);
                    var normalizedPrefix = RouteMatcher.NormalizePathPrefix(rawRoute.PathPrefix);

                    if (string.IsNullOrEmpty(normalizedPrefix))
                        return SnapshotValidationResult.Failure($"Lane '{laneId}' contains a route with empty pathPrefix.");

                    var routeKey = $"{normalizedMethod}|{normalizedPrefix}";
                    if (!seenRoutes.Add(routeKey))
                        return SnapshotValidationResult.Failure(
                            $"Duplicate or ambiguous route detected after normalization: '{normalizedMethod} {normalizedPrefix}'.");

                    var rule = new RouteRule(normalizedMethod, normalizedPrefix, laneId);
                    laneRoutes.Add(rule);
                }
            }

            var laneConfig = new LaneConfig(
                laneId,
                rawLane.BaseTps,
                rawLane.Priority,
                rawLane.Enabled,
                enforcementMode,
                allowedClients,
                laneRoutes,
                upstreamId,
                rawLane.MaxTpsPerClient);

            builtLanes.Add(laneConfig);
            foreach (var r in laneRoutes)
            {
                routePairs.Add((r, laneConfig));
            }
        }

        if (rawDefault is null)
            return SnapshotValidationResult.Failure("Mandatory 'default' lane is missing.");

        if (builtLanes.Count > 1 && rawDefault.Priority <= maxOtherPriority)
            return SnapshotValidationResult.Failure(
                $"The 'default' lane must have the lowest priority (highest numeric value). Current: {rawDefault.Priority}, max categorized: {maxOtherPriority}.");

        if (upstreamsById.Count > 0)
        {
            foreach (var (upId, upSum) in sumBaseTpsByUpstream)
            {
                var up = upstreamsById[upId];
                var upCeiling = up.GlobalMaxTps - up.SafetyMarginTps;
                if (upSum > upCeiling)
                    return SnapshotValidationResult.Failure(
                        $"Sum of baseTps ({upSum}) for upstream '{upId}' exceeds effective ceiling ({upCeiling} = globalMaxTps {up.GlobalMaxTps} - safetyMarginTps {up.SafetyMarginTps}).");
            }
        }
        else
        {
            var effectiveCeiling = raw.GlobalMaxTps - raw.SafetyMarginTps;
            if (sumBaseTps > effectiveCeiling)
                return SnapshotValidationResult.Failure(
                    $"Sum of baseTps ({sumBaseTps}) exceeds effective ceiling ({effectiveCeiling} = globalMaxTps {raw.GlobalMaxTps} - safetyMarginTps {raw.SafetyMarginTps}).");
        }

        var defaultLane = builtLanes.First(l =>
            string.Equals(l.Id, LaneConfig.DefaultLaneId, StringComparison.OrdinalIgnoreCase));

        var routeMatcher = new RouteMatcher(routePairs, defaultLane);
        var snapshot = new GatewaySnapshot(
            raw.ConfigVersion,
            raw.ConfigHash ?? string.Empty,
            raw.GlobalMaxTps,
            raw.SafetyMarginTps,
            loadedAtUtc,
            builtLanes,
            routeMatcher,
            raw.PreviousConfigVersion,
            raw.UpdatedBy,
            raw.UpdatedAt,
            builtUpstreams);

        return SnapshotValidationResult.Success(snapshot);
    }

    private static bool IsDisallowedLiteralIp(System.Net.IPAddress ip)
    {
        if (System.Net.IPAddress.IsLoopback(ip) ||
            ip.Equals(System.Net.IPAddress.Any) ||
            ip.Equals(System.Net.IPAddress.IPv6Any))
        {
            return true;
        }

        if (ip.AddressFamily == System.Net.Sockets.AddressFamily.InterNetwork)
        {
            var b = ip.GetAddressBytes();
            // 169.254.0.0/16 (link-local/metadata) or 224.0.0.0/4 (multicast)
            return (b[0] == 169 && b[1] == 254) || (b[0] >= 224 && b[0] <= 239);
        }

        return ip.IsIPv6LinkLocal || ip.IsIPv6Multicast;
    }

    private static bool TryParseEnforcementMode(string? rawMode, out EnforcementMode mode)
    {
        if (string.IsNullOrWhiteSpace(rawMode) ||
            string.Equals(rawMode.Trim(), "enforce", StringComparison.OrdinalIgnoreCase))
        {
            mode = EnforcementMode.Enforce;
            return true;
        }

        if (string.Equals(rawMode.Trim(), "shadow", StringComparison.OrdinalIgnoreCase))
        {
            mode = EnforcementMode.Shadow;
            return true;
        }

        mode = default;
        return false;
    }
}
