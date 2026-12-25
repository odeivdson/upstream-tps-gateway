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
    string? UpdatedAt = null);

public sealed record RawLaneConfig(
    string Id,
    int BaseTps,
    int Priority,
    bool Enabled,
    string EnforcementMode,
    IReadOnlyList<string>? AllowedClientIds,
    IReadOnlyList<RawRouteRule>? Routes);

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
public static class SnapshotValidator
{
    public static SnapshotValidationResult ValidateAndBuild(
        RawGatewayConfig? raw,
        DateTimeOffset loadedAtUtc)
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

        var laneIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var seenRoutes = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var builtLanes = new List<LaneConfig>(raw.Lanes.Count);
        var routePairs = new List<(RouteRule Rule, LaneConfig Lane)>();

        var sumBaseTps = 0;
        RawLaneConfig? rawDefault = null;
        var minOtherPriority = int.MaxValue;
        var maxOtherPriority = int.MinValue;

        foreach (var rawLane in raw.Lanes)
        {
            if (string.IsNullOrWhiteSpace(rawLane.Id))
                return SnapshotValidationResult.Failure("Lane id cannot be null or whitespace.");

            var laneId = rawLane.Id.Trim();
            if (!laneIds.Add(laneId))
                return SnapshotValidationResult.Failure($"Duplicate lane id detected: '{laneId}'.");

            if (rawLane.BaseTps < 0)
                return SnapshotValidationResult.Failure($"Lane '{laneId}' has negative baseTps: {rawLane.BaseTps}.");

            if (rawLane.Priority <= 0)
                return SnapshotValidationResult.Failure($"Lane '{laneId}' has invalid priority: {rawLane.Priority}. Must be > 0.");

            if (!TryParseEnforcementMode(rawLane.EnforcementMode, out var enforcementMode))
                return SnapshotValidationResult.Failure(
                    $"Lane '{laneId}' has invalid enforcementMode: '{rawLane.EnforcementMode}'. Expected 'enforce' or 'shadow'.");

            sumBaseTps += rawLane.BaseTps;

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
                laneRoutes);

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

        var effectiveCeiling = raw.GlobalMaxTps - raw.SafetyMarginTps;
        if (sumBaseTps > effectiveCeiling)
            return SnapshotValidationResult.Failure(
                $"Sum of baseTps ({sumBaseTps}) exceeds effective ceiling ({effectiveCeiling} = globalMaxTps {raw.GlobalMaxTps} - safetyMarginTps {raw.SafetyMarginTps}).");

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
            raw.UpdatedAt);

        return SnapshotValidationResult.Success(snapshot);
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
