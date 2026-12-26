using Gateway.Domain.Models;
using Gateway.Domain.Validation;

namespace Gateway.UnitTests;

public sealed class SnapshotValidatorTests
{
    private static RawGatewayConfig CreateValidRawConfig(int globalMaxTps = 25) =>
        new(
            ConfigVersion: 1,
            ConfigHash: "abc123",
            GlobalMaxTps: globalMaxTps,
            SafetyMarginTps: 0,
            Lanes:
            [
                new RawLaneConfig("payments", 8, 1, true, "enforce", ["svc-payments-client"],
                    [new RawRouteRule("POST", "/api/v1/payments")]),
                new RawLaneConfig("orders", 6, 2, true, "enforce", null,
                    [new RawRouteRule("*", "/api/v1/orders")]),
                new RawLaneConfig("customers", 5, 3, true, "shadow", null,
                    [new RawRouteRule("GET", "/api/v1/customers")]),
                new RawLaneConfig("notifications", 4, 4, true, "enforce", null,
                    [new RawRouteRule("POST", "/api/v1/notifications")]),
                new RawLaneConfig("default", 2, 999, true, "enforce", null, [])
            ]);

    [Fact]
    public void ValidateAndBuild_Should_Succeed_For_Valid_Config()
    {
        var result = SnapshotValidator.ValidateAndBuild(CreateValidRawConfig(), DateTimeOffset.UtcNow);

        Assert.True(result.IsValid);
        Assert.NotNull(result.Snapshot);
        Assert.Equal(25, result.Snapshot!.GlobalMaxTps);
        Assert.Equal(5, result.Snapshot.Lanes.Count);
        Assert.Equal(EnforcementMode.Shadow, result.Snapshot.LanesById["customers"].EnforcementMode);
    }

    [Fact]
    public void ValidateAndBuild_Should_Reject_When_SumBaseTps_Exceeds_GlobalMaxTps()
    {
        var raw = CreateValidRawConfig(globalMaxTps: 20); // sum = 25 > 20
        var result = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow);

        Assert.False(result.IsValid);
        Assert.Null(result.Snapshot);
        Assert.Contains("exceeds effective ceiling", result.ErrorMessage);
    }

    [Fact]
    public void ValidateAndBuild_Should_Reject_When_DefaultLane_Is_Missing()
    {
        var raw = CreateValidRawConfig();
        var withoutDefault = raw with { Lanes = raw.Lanes.Where(l => l.Id != "default").ToList() };

        var result = SnapshotValidator.ValidateAndBuild(withoutDefault, DateTimeOffset.UtcNow);

        Assert.False(result.IsValid);
        Assert.Contains("default", result.ErrorMessage, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateAndBuild_Should_Reject_When_DefaultLane_DoesNotHave_LowestPriority()
    {
        var raw = CreateValidRawConfig();
        var badLanes = raw.Lanes.Select(l => l.Id == "default" ? l with { Priority = 2 } : l).ToList();
        var result = SnapshotValidator.ValidateAndBuild(raw with { Lanes = badLanes }, DateTimeOffset.UtcNow);

        Assert.False(result.IsValid);
        Assert.Contains("lowest priority", result.ErrorMessage, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateAndBuild_Should_Reject_Duplicate_Routes_After_Normalization()
    {
        var raw = new RawGatewayConfig(
            1, "h", 25, 0,
            [
                new RawLaneConfig("payments", 10, 1, true, "enforce", null,
                    [new RawRouteRule("GET", "/api/v1/orders/")]),
                new RawLaneConfig("orders", 10, 2, true, "enforce", null,
                    [new RawRouteRule("get", "/API/V1/ORDERS")]),
                new RawLaneConfig("default", 5, 999, true, "enforce", null, [])
            ]);

        var result = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow);

        Assert.False(result.IsValid);
        Assert.Contains("Duplicate or ambiguous route", result.ErrorMessage);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-5)]
    public void ValidateAndBuild_Should_Reject_NonPositive_GlobalMaxTps(int globalMax)
    {
        var raw = CreateValidRawConfig(globalMaxTps: globalMax);
        var result = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow);

        Assert.False(result.IsValid);
    }

    [Fact]
    public void ValidateAndBuild_Should_Reject_Invalid_EnforcementMode()
    {
        var raw = CreateValidRawConfig();
        var badLanes = raw.Lanes.Select(l => l.Id == "payments" ? l with { EnforcementMode = "unknown" } : l).ToList();
        var result = SnapshotValidator.ValidateAndBuild(raw with { Lanes = badLanes }, DateTimeOffset.UtcNow);

        Assert.False(result.IsValid);
        Assert.Contains("enforcementMode", result.ErrorMessage);
    }

    [Fact]
    public void ValidateAndBuild_Should_Reject_When_SumBaseTps_Exceeds_GlobalMax_Minus_SafetyMargin()
    {
        var raw = CreateValidRawConfig(globalMaxTps: 25) with { SafetyMarginTps = 5 }; // effective ceiling = 20 < sum 25
        var result = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow);

        Assert.False(result.IsValid);
        Assert.Contains("effective ceiling", result.ErrorMessage);
    }
}
