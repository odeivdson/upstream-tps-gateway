using Gateway.Domain.Routing;

namespace Gateway.Domain.Models;

/// <summary>
/// Snapshot imutavel e validado da configuracao do gateway.
/// Publicado atomicamente via Interlocked.Exchange e lido no hot path via Volatile.Read.
/// </summary>
public sealed class GatewaySnapshot
{
    public long ConfigVersion { get; }
    public string ConfigHash { get; }
    public int GlobalMaxTps { get; }
    public int SafetyMarginTps { get; }
    public DateTimeOffset LoadedAtUtc { get; }
    public IReadOnlyList<LaneConfig> Lanes { get; }
    public IReadOnlyDictionary<string, LaneConfig> LanesById { get; }
    public LaneConfig DefaultLane { get; }
    public RouteMatcher RouteMatcher { get; }
    public long? PreviousConfigVersion { get; }
    public string? UpdatedBy { get; }
    public string? UpdatedAt { get; }
    public IReadOnlyList<UpstreamConfig> Upstreams { get; }
    public IReadOnlyDictionary<string, UpstreamConfig> UpstreamsById { get; }

    public GatewaySnapshot(
        long configVersion,
        string configHash,
        int globalMaxTps,
        int safetyMarginTps,
        DateTimeOffset loadedAtUtc,
        IReadOnlyList<LaneConfig> lanes,
        RouteMatcher routeMatcher,
        long? previousConfigVersion = null,
        string? updatedBy = null,
        string? updatedAt = null,
        IReadOnlyList<UpstreamConfig>? upstreams = null)
    {
        ConfigVersion = configVersion;
        ConfigHash = configHash;
        GlobalMaxTps = globalMaxTps;
        SafetyMarginTps = safetyMarginTps;
        LoadedAtUtc = loadedAtUtc;
        Lanes = lanes;
        RouteMatcher = routeMatcher;
        PreviousConfigVersion = previousConfigVersion;
        UpdatedBy = updatedBy;
        UpdatedAt = updatedAt;

        var dict = new Dictionary<string, LaneConfig>(lanes.Count, StringComparer.OrdinalIgnoreCase);
        LaneConfig? defaultLane = null;
        foreach (var lane in lanes)
        {
            dict[lane.Id] = lane;
            if (string.Equals(lane.Id, LaneConfig.DefaultLaneId, StringComparison.OrdinalIgnoreCase))
            {
                defaultLane = lane;
            }
        }

        LanesById = dict;
        DefaultLane = defaultLane ?? throw new ArgumentException("Snapshot must contain a 'default' lane.", nameof(lanes));

        var effectiveUpstreams = upstreams is { Count: > 0 }
            ? upstreams
            : Array.Empty<UpstreamConfig>();
        var upDict = new Dictionary<string, UpstreamConfig>(effectiveUpstreams.Count, StringComparer.OrdinalIgnoreCase);
        foreach (var up in effectiveUpstreams)
        {
            upDict[up.Id] = up;
        }
        Upstreams = effectiveUpstreams;
        UpstreamsById = upDict;
    }

    public UpstreamConfig? ResolveUpstream(LaneConfig lane) =>
        UpstreamsById.TryGetValue(lane.UpstreamId, out var upstream) ? upstream : null;
}
