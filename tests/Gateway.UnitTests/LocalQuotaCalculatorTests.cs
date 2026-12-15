using Gateway.Domain.Quotas;
using Gateway.Domain.Validation;

namespace Gateway.UnitTests;

public sealed class LocalQuotaCalculatorTests
{
    private static Gateway.Domain.Models.GatewaySnapshot BuildSnapshot(bool disableNotifications = false)
    {
        var raw = new RawGatewayConfig(
            1, "h", 25, 0,
            [
                new RawLaneConfig("payments", 8, 1, true, "enforce", null, []),
                new RawLaneConfig("orders", 6, 2, true, "enforce", null, []),
                new RawLaneConfig("customers", 5, 3, true, "enforce", null, []),
                new RawLaneConfig("notifications", 4, 4, !disableNotifications, "enforce", null, []),
                new RawLaneConfig("default", 2, 999, true, "enforce", null, [])
            ]);

        return SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow).Snapshot!;
    }

    [Fact]
    public void Calculate_SingleReplica_Should_Not_Exceed_InstanceMaxTps()
    {
        var snapshot = BuildSnapshot();

        var quotas = LocalQuotaCalculator.Calculate(snapshot, effectiveGlobalMaxTps: 25, replicaCount: 1);

        var totalStandardTps = quotas.Values.Where(q => !q.IsFractional).Sum(q => q.Capacity);
        Assert.True(totalStandardTps <= 25);
        Assert.Equal(1, quotas["default"].Capacity);
        Assert.True(quotas["payments"].Capacity >= quotas["orders"].Capacity);
        Assert.True(quotas["orders"].Capacity >= quotas["customers"].Capacity);
    }

    [Fact]
    public void Calculate_ManyReplicas_Should_Use_FractionalWindow_Without_Starvation()
    {
        var snapshot = BuildSnapshot();

        // 10 replicas -> instanceMaxTps = 2 para 5 lanes
        var quotas = LocalQuotaCalculator.Calculate(snapshot, effectiveGlobalMaxTps: 25, replicaCount: 10);

        var standardTotal = quotas.Values.Where(q => !q.IsFractional).Sum(q => q.Capacity);
        Assert.Equal(2, standardTotal);

        // Nenhuma lane habilitada fica com 0 absoluto (starvation)
        foreach (var q in quotas.Values)
        {
            Assert.True(q.Capacity >= 1);
        }

        Assert.True(quotas["notifications"].IsFractional);
        Assert.Equal(LocalQuotaCalculator.DefaultOverflowWindowMs, quotas["notifications"].WindowMs);
    }

    [Fact]
    public void Calculate_Should_Assign_Zero_To_Disabled_Lane()
    {
        var snapshot = BuildSnapshot(disableNotifications: true);

        var quotas = LocalQuotaCalculator.Calculate(snapshot, effectiveGlobalMaxTps: 25, replicaCount: 1);

        Assert.Equal(0, quotas["notifications"].Capacity);
        Assert.False(quotas["notifications"].IsFractional);
    }
}
