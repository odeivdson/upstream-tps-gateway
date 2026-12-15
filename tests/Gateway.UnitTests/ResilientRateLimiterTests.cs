using Gateway.Application.Ports;
using Gateway.Domain.Validation;
using Gateway.Infrastructure.RateLimiting;
using Gateway.Infrastructure.Resilience;
using Gateway.Infrastructure.Telemetry;

namespace Gateway.UnitTests;

public sealed class ResilientRateLimiterTests
{
    private sealed class FixedReplicaDiscovery(int count) : IReplicaDiscovery
    {
        public int GetActiveReplicaCount() => count;
    }

    [Fact]
    public async Task LocalFallback_With_FractionalLanes_Should_Not_Exceed_InstanceMaxTps()
    {
        var raw = new RawGatewayConfig(
            1, "h", 25, 0,
            [
                new RawLaneConfig("payments", 8, 1, true, "enforce", null, []),
                new RawLaneConfig("orders", 6, 2, true, "enforce", null, []),
                new RawLaneConfig("customers", 5, 3, true, "enforce", null, []),
                new RawLaneConfig("notifications", 4, 4, true, "enforce", null, []),
                new RawLaneConfig("default", 2, 999, true, "enforce", null, [])
            ]);
        var snapshot = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow).Snapshot!;

        // Circuito forcado para Open
        var cb = new LockFreeCircuitBreaker(failureThreshold: 1, openDurationMs: 60_000);
        cb.TryEnter(out var probe);
        cb.RecordFailure(probe);
        Assert.Equal(CircuitState.Open, cb.CurrentState);

        // 10 replicas -> instanceMaxTps = 2 para 5 lanes (3 delas com janela fracionada)
        var limiter = new ResilientRateLimiter(
            new RedisLuaRateLimiter(null!),
            cb,
            new AimdCeilingController(),
            new FixedReplicaDiscovery(10),
            new BasicGatewayTelemetry());

        var allowed = 0;
        var denied = 0;

        foreach (var lane in snapshot.Lanes)
        {
            var decision = await limiter.TryAcquireAsync(snapshot, lane, CancellationToken.None);
            if (decision.IsAllowed)
            {
                allowed++;
            }
            else
            {
                denied++;
                Assert.Equal("rate_limited_local", decision.DecisionHeaderValue);
            }
        }

        // Teto global da instancia (2 TPS) impede que as 5 lanes somadas passem 5 reqs na mesma janela
        Assert.Equal(2, allowed);
        Assert.Equal(3, denied);
    }
}
