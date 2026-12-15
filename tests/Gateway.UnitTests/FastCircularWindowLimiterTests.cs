using Gateway.Infrastructure.Resilience;

namespace Gateway.UnitTests;

public sealed class FastCircularWindowLimiterTests
{
    [Fact]
    public void TryAcquire_Should_Enforce_Exact_Capacity_Within_Window_And_Recover_After()
    {
        const long freq = 1000; // 1 tick = 1 ms
        long now = 10_000;

        var limiter = new FastCircularWindowLimiter(
            capacity: 5,
            windowMs: 1000,
            timestampProvider: () => now,
            ticksPerSecondOverride: freq);

        for (var i = 0; i < 5; i++)
        {
            Assert.True(limiter.TryAcquire());
        }

        // 6a chamada dentro da mesma janela falha imediatamente sem spin
        Assert.False(limiter.TryAcquire());

        // Avanca 1.000 ms -> todos os 5 slots expiraram
        now += 1000;
        for (var i = 0; i < 5; i++)
        {
            Assert.True(limiter.TryAcquire());
        }
        Assert.False(limiter.TryAcquire());
    }

    [Fact]
    public void TryAcquire_FractionalWindow_Should_Allow_One_Per_OverflowWindow()
    {
        const long freq = 1000;
        long now = 10_000;

        var limiter = new FastCircularWindowLimiter(
            capacity: 1,
            windowMs: 5000,
            timestampProvider: () => now,
            ticksPerSecondOverride: freq);

        Assert.True(limiter.TryAcquire());
        Assert.False(limiter.TryAcquire());

        now += 4999;
        Assert.False(limiter.TryAcquire());

        now += 1;
        Assert.True(limiter.TryAcquire());
    }

    [Fact]
    public void TryAcquire_HotPath_Should_Allocate_Zero_Bytes()
    {
        var limiter = new FastCircularWindowLimiter(capacity: 100, windowMs: 1000);

        // Warm-up JIT
        _ = limiter.TryAcquire();

        var before = GC.GetAllocatedBytesForCurrentThread();
        var allowed = limiter.TryAcquire();
        var after = GC.GetAllocatedBytesForCurrentThread();

        Assert.True(allowed);
        Assert.Equal(0, after - before);
    }

    [Fact]
    public async Task TryAcquire_ConcurrentBurst_Should_Never_Exceed_Capacity()
    {
        var limiter = new FastCircularWindowLimiter(capacity: 5, windowMs: 1000);

        var tasks = Enumerable.Range(0, 64)
            .Select(_ => Task.Run(() => limiter.TryAcquire()));
        var results = await Task.WhenAll(tasks);

        Assert.InRange(results.Count(x => x), 1, 5);
    }
}
