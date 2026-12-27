using System.Net;
using Gateway.Domain.Models;
using Gateway.Domain.Validation;
using Gateway.Infrastructure.Resilience;

namespace Gateway.UnitTests;

public sealed class ReviewFixesTests
{
    [Theory]
    [InlineData("127.0.0.1", true)]
    [InlineData("::1", true)]
    [InlineData("::ffff:127.0.0.1", true)]
    [InlineData("::ffff:169.254.169.254", true)]
    [InlineData("::ffff:10.0.0.5", true)]
    [InlineData("10.0.0.1", true)]
    [InlineData("172.16.0.1", true)]
    [InlineData("192.168.1.10", true)]
    [InlineData("100.64.0.1", true)]
    [InlineData("169.254.169.254", true)]
    [InlineData("fc00::1", true)]
    [InlineData("fd12:3456::1", true)]
    [InlineData("93.184.216.34", false)]
    [InlineData("8.8.8.8", false)]
    public void UpstreamIpGuard_Should_Block_Mapped_IPv6_And_Private_Ranges(string ipString, bool expectedBlocked)
    {
        var ip = IPAddress.Parse(ipString);
        Assert.Equal(expectedBlocked, UpstreamIpGuard.IsInternalOrDisallowed(ip));
    }

    [Fact]
    public void LockFreeCircuitBreaker_Should_Fence_Stale_Orphaned_HalfOpen_Probe_Token()
    {
        long now = 1000;
        var cb = new LockFreeCircuitBreaker(
            failureThreshold: 1,
            openDurationMs: 1000,
            cooldownMs: 500,
            tickProvider: () => now,
            probeLeaseMs: 2000);

        Assert.True(cb.TryEnter(out var p0, out var t0));
        cb.RecordFailure(p0, t0);
        Assert.Equal(CircuitState.Open, cb.CurrentState);

        now += 1000;
        Assert.True(cb.TryEnter(out var probeA, out var tokenA));
        Assert.True(probeA);

        // Probe A stalls past lease -> Thread B reclaims with a newer generation token
        now += 2000;
        Assert.True(cb.TryEnter(out var probeB, out var tokenB));
        Assert.True(probeB);
        Assert.NotEqual(tokenA, tokenB);

        // Stale Thread A completes with failure or release -> must NOT reopen or clear Thread B's probe
        cb.RecordFailure(probeA, tokenA);
        cb.ReleaseHalfOpenProbe(tokenA);
        Assert.Equal(CircuitState.HalfOpen, cb.CurrentState);

        // Active Thread B succeeds -> transitions cleanly to Closed
        cb.RecordSuccess(probeB, tokenB);
        Assert.Equal(CircuitState.Closed, cb.CurrentState);
        Assert.True(cb.IsInCooldown);
    }

    [Fact]
    public void FastCircularWindowLimiter_Rollback_Should_Restore_Slot_For_Composite_Denial()
    {
        const long freq = 1000;
        long now = 10_000;
        var limiter = new FastCircularWindowLimiter(capacity: 1, windowMs: 1000, () => now, freq);

        Assert.True(limiter.TryAcquireWithSlot(out var idx, out var acqTs, out var prevTs));
        Assert.False(limiter.TryAcquire());

        limiter.Rollback(idx, acqTs, prevTs);

        // Slot restored -> next caller can acquire within the same millisecond
        Assert.True(limiter.TryAcquire());
    }

    [Fact]
    public void PriorityBulkheadInvoker_Should_Drain_Retired_Invokers_After_Grace_Period()
    {
        using var bulkhead = new PriorityBulkheadInvoker(retireGracePeriod: TimeSpan.FromSeconds(30));
        var lane = new LaneConfig("payments", 8, 1, true, EnforcementMode.Enforce, new HashSet<string>(), []);

        var up1 = new UpstreamConfig("partner-a", "https://example.com", 25, 0, MaxConnectionsHighPriority: 10, MaxConnectionsNormalPriority: 20);
        var up2 = new UpstreamConfig("partner-a", "https://example.com", 25, 0, MaxConnectionsHighPriority: 25, MaxConnectionsNormalPriority: 50);

        _ = bulkhead.GetInvoker(lane, up1);
        Assert.Equal(0, bulkhead.RetiredPoolCount);

        _ = bulkhead.GetInvoker(lane, up2);
        Assert.Equal(2, bulkhead.RetiredPoolCount);

        bulkhead.DrainExpiredRetiredInvokers(DateTimeOffset.UtcNow.AddSeconds(10));
        Assert.Equal(2, bulkhead.RetiredPoolCount);

        bulkhead.DrainExpiredRetiredInvokers(DateTimeOffset.UtcNow.AddSeconds(31));
        Assert.Equal(0, bulkhead.RetiredPoolCount);
    }

    [Fact]
    public void RedisClusterAimd_Keys_Should_Share_HashTag_Per_Upstream()
    {
        var red = RedisClusterAimdController.GetReductionKey("partner-x").ToString();
        var cd = RedisClusterAimdController.GetCooldownKey("partner-x").ToString();
        var rec = RedisClusterAimdController.GetRecoveryCooldownKey("partner-x").ToString();

        Assert.Contains("{partner-x}", red);
        Assert.Contains("{partner-x}", cd);
        Assert.Contains("{partner-x}", rec);
    }
}
