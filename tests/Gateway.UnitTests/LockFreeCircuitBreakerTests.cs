using Gateway.Infrastructure.Resilience;

namespace Gateway.UnitTests;

public sealed class LockFreeCircuitBreakerTests
{
    [Fact]
    public void CircuitBreaker_Should_Open_After_Threshold_And_Allow_Single_HalfOpen_Probe()
    {
        long now = 1000;
        var cb = new LockFreeCircuitBreaker(
            failureThreshold: 3,
            openDurationMs: 5000,
            cooldownMs: 1000,
            tickProvider: () => now);

        Assert.Equal(CircuitState.Closed, cb.CurrentState);

        // 3 falhas consecutivas abrem o circuito
        for (var i = 0; i < 3; i++)
        {
            Assert.True(cb.TryEnter(out var probe));
            Assert.False(probe);
            cb.RecordFailure(probe);
        }

        Assert.Equal(CircuitState.Open, cb.CurrentState);
        Assert.False(cb.TryEnter(out _));

        // Avanca o tempo alem de openDurationMs -> HalfOpen permite APENAS 1 probe
        now += 5000;
        Assert.True(cb.TryEnter(out var firstProbe));
        Assert.True(firstProbe);
        Assert.Equal(CircuitState.HalfOpen, cb.CurrentState);

        // Segunda chamada concorrente durante probe e rejeitada imediatamente
        Assert.False(cb.TryEnter(out var secondProbe));
        Assert.False(secondProbe);

        // Sucesso no probe fecha o circuito e ativa cooldown anti-split-brain
        cb.RecordSuccess(firstProbe);
        Assert.Equal(CircuitState.Closed, cb.CurrentState);
        Assert.True(cb.IsInCooldown);

        // Apos cooldownMs, cooldown encerra
        now += 1000;
        Assert.False(cb.IsInCooldown);
    }

    [Fact]
    public void CircuitBreaker_Should_Reopen_When_HalfOpen_Probe_Fails()
    {
        long now = 1000;
        var cb = new LockFreeCircuitBreaker(
            failureThreshold: 1,
            openDurationMs: 2000,
            cooldownMs: 1000,
            tickProvider: () => now);

        Assert.True(cb.TryEnter(out var p0));
        cb.RecordFailure(p0);
        Assert.Equal(CircuitState.Open, cb.CurrentState);

        now += 2000;
        Assert.True(cb.TryEnter(out var probe));
        Assert.True(probe);
        cb.RecordFailure(probe);

        Assert.Equal(CircuitState.Open, cb.CurrentState);
        Assert.False(cb.IsInCooldown);
    }
}
