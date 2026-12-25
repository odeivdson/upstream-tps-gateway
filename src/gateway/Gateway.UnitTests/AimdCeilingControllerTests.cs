using Gateway.Infrastructure.Resilience;

namespace Gateway.UnitTests;

public sealed class AimdCeilingControllerTests
{
    [Fact]
    public void Aimd_Should_Reduce_Ceiling_On_429_And_Recover_Gradually()
    {
        var aimd = new AimdCeilingController(recoverySuccessThreshold: 5, maxReductionTps: 10);

        Assert.Equal(25, aimd.GetEffectiveGlobalMaxTps(25, 0));

        // 1o 429 -> reduz em 2
        aimd.RecordUpstreamStatus(429);
        Assert.Equal(23, aimd.GetEffectiveGlobalMaxTps(25, 0));

        // 2o 429 -> dobra reducao para 4
        aimd.RecordUpstreamStatus(429);
        Assert.Equal(21, aimd.GetEffectiveGlobalMaxTps(25, 0));

        // 5 respostas 200 OK -> recupera 1 TPS (reducao cai de 4 para 3)
        for (var i = 0; i < 5; i++)
        {
            aimd.RecordUpstreamStatus(200);
        }
        Assert.Equal(22, aimd.GetEffectiveGlobalMaxTps(25, 0));
    }

    [Fact]
    public void Aimd_Should_Debounce_Concurrent_429s_And_Ignore_404_500_For_Recovery()
    {
        long now = 1000;
        var aimd = new AimdCeilingController(
            recoverySuccessThreshold: 2,
            maxReductionTps: 10,
            decreaseCooldownMs: 1000,
            tickProvider: () => now);

        // Multiplos 429s na mesma janela -> apenas 1 reducao (-2 TPS)
        aimd.RecordUpstreamStatus(429);
        aimd.RecordUpstreamStatus(429);
        aimd.RecordUpstreamStatus(429);
        Assert.Equal(23, aimd.GetEffectiveGlobalMaxTps(25, 0));

        // 404 e 500 nao devem recuperar o teto
        aimd.RecordUpstreamStatus(404);
        aimd.RecordUpstreamStatus(500);
        aimd.RecordUpstreamStatus(503);
        Assert.Equal(23, aimd.GetEffectiveGlobalMaxTps(25, 0));

        // Apos cooldown, novo 429 reduz novamente
        now += 1000;
        aimd.RecordUpstreamStatus(429);
        Assert.Equal(21, aimd.GetEffectiveGlobalMaxTps(25, 0));
    }
}
