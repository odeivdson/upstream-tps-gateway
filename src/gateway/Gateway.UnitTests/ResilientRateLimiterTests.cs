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

    [Fact]
    public async Task LocalFallback_Denied_LowPriority_Lane_Should_Not_Starve_HighPriority_Lane()
    {
        var raw = new RawGatewayConfig(
            1, "h1", 25, 0,
            [
                new RawLaneConfig("payments", 8, 1, true, "enforce", null, []),
                new RawLaneConfig("orders", 6, 2, true, "enforce", null, []),
                new RawLaneConfig("customers", 5, 3, true, "enforce", null, []),
                new RawLaneConfig("notifications", 4, 4, true, "enforce", null, []),
                new RawLaneConfig("default", 2, 999, true, "enforce", null, [])
            ]);
        var snapshot = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow).Snapshot!;

        var cb = new LockFreeCircuitBreaker(failureThreshold: 1, openDurationMs: 60_000);
        cb.TryEnter(out var probe);
        cb.RecordFailure(probe);

        var limiter = new ResilientRateLimiter(
            new RedisLuaRateLimiter(null!),
            cb,
            new AimdCeilingController(),
            new FixedReplicaDiscovery(1),
            new BasicGatewayTelemetry());

        var defaultLane = snapshot.LanesById["default"];
        var paymentsLane = snapshot.LanesById["payments"];

        // 30 chamadas na lane default (cota local = 1 TPS): 29 negadas nao devem queimar slots do InstanceLimiter
        var defaultAllowed = 0;
        for (var i = 0; i < 30; i++)
        {
            var dec = await limiter.TryAcquireAsync(snapshot, defaultLane, CancellationToken.None);
            if (dec.IsAllowed) defaultAllowed++;
        }
        Assert.Equal(1, defaultAllowed);

        // Payments (P1) deve continuar conseguindo consumir sua cota normalmente
        var paymentsDec = await limiter.TryAcquireAsync(snapshot, paymentsLane, CancellationToken.None);
        Assert.True(paymentsDec.IsAllowed);
    }

    [Fact]
    public async Task LocalFallback_Shadow_Lane_Should_Not_Consume_InstanceLimiter()
    {
        var raw = new RawGatewayConfig(
            1, "h-shadow", 25, 0,
            [
                new RawLaneConfig("payments", 10, 1, true, "enforce", null, []),
                new RawLaneConfig("default", 2, 999, true, "shadow", null, [])
            ]);
        var snapshot = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow).Snapshot!;

        var cb = new LockFreeCircuitBreaker(failureThreshold: 1, openDurationMs: 60_000);
        cb.TryEnter(out var probe);
        cb.RecordFailure(probe);

        var limiter = new ResilientRateLimiter(
            new RedisLuaRateLimiter(null!),
            cb,
            new AimdCeilingController(),
            new FixedReplicaDiscovery(10), // instanceMaxTps = 2
            new BasicGatewayTelemetry());

        var defaultShadow = snapshot.LanesById["default"];
        var paymentsLane = snapshot.LanesById["payments"];

        for (var i = 0; i < 10; i++)
        {
            var shadowDec = await limiter.TryAcquireAsync(snapshot, defaultShadow, CancellationToken.None);
            Assert.True(shadowDec.IsAllowed);
        }

        var paymentsDec = await limiter.TryAcquireAsync(snapshot, paymentsLane, CancellationToken.None);
        Assert.True(paymentsDec.IsAllowed);
    }
}
