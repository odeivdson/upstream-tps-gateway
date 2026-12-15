using Gateway.Domain.Models;
using Gateway.Domain.Routing;
using Gateway.Domain.Validation;

namespace Gateway.UnitTests;

public sealed class RouteMatcherTests
{
    private static GatewaySnapshot BuildTestSnapshot()
    {
        var raw = new RawGatewayConfig(
            1, "h", 25, 0,
            [
                new RawLaneConfig("payments-post", 5, 1, true, "enforce", null,
                    [new RawRouteRule("POST", "/api/v1/payments")]),
                new RawLaneConfig("payments-any", 5, 2, true, "enforce", null,
                    [new RawRouteRule("*", "/api/v1/payments")]),
                new RawLaneConfig("payments-instant", 5, 3, true, "enforce", null,
                    [new RawRouteRule("*", "/api/v1/payments/instant")]),
                new RawLaneConfig("orders", 5, 4, true, "enforce", null,
                    [new RawRouteRule("*", "/api/v1/orders")]),
                new RawLaneConfig("default", 5, 999, true, "enforce", null, [])
            ]);

        return SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow).Snapshot!;
    }

    [Fact]
    public void Match_Should_Prefer_LongestPrefix_Over_ShorterPrefix()
    {
        var snapshot = BuildTestSnapshot();

        var lane = snapshot.RouteMatcher.Match("POST".AsSpan(), "/api/v1/payments/instant/123".AsSpan());

        Assert.Equal("payments-instant", lane.Id);
    }

    [Fact]
    public void Match_Should_Prefer_SpecificMethod_Over_Wildcard_At_Same_Prefix()
    {
        var snapshot = BuildTestSnapshot();

        var postLane = snapshot.RouteMatcher.Match("POST".AsSpan(), "/api/v1/payments/".AsSpan());
        var getLane = snapshot.RouteMatcher.Match("GET".AsSpan(), "/API/V1/PAYMENTS".AsSpan());

        Assert.Equal("payments-post", postLane.Id);
        Assert.Equal("payments-any", getLane.Id);
    }

    [Fact]
    public void Match_Should_Respect_Segment_Boundaries_And_Fallback_To_Default()
    {
        var snapshot = BuildTestSnapshot();

        var partialSegment = snapshot.RouteMatcher.Match("GET".AsSpan(), "/api/v1/order".AsSpan());
        var unknown = snapshot.RouteMatcher.Match("GET".AsSpan(), "/unknown/path".AsSpan());

        Assert.Equal("default", partialSegment.Id);
        Assert.Equal("default", unknown.Id);
    }

    [Fact]
    public void Match_HotPath_Should_Allocate_Zero_Bytes()
    {
        var snapshot = BuildTestSnapshot();
        var matcher = snapshot.RouteMatcher;
        var method = "POST".AsSpan();
        var path = "/api/v1/payments/instant/999".AsSpan();

        // Warm-up JIT
        _ = matcher.Match(method, path);

        var before = GC.GetAllocatedBytesForCurrentThread();
        var matched = matcher.Match(method, path);
        var after = GC.GetAllocatedBytesForCurrentThread();

        Assert.Equal("payments-instant", matched.Id);
        Assert.Equal(0, after - before);
    }
}
