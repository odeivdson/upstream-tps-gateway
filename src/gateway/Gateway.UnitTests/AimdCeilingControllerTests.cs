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
}
