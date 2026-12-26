using Gateway.Api.Controllers;
using Gateway.Application.Ports;
using Gateway.Domain.Models;
using Gateway.Domain.Validation;
using Gateway.Infrastructure.Resilience;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Configuration;
using StackExchange.Redis;

namespace Gateway.UnitTests;

public sealed class PriorityQueueAndConfigApiTests
{
    private sealed class StubTokenValidator(TokenValidationOutcome outcome) : ITokenValidator
    {
        public bool IsInitialized => true;
        public TokenValidationOutcome ValidateBearerHeader(ReadOnlySpan<char> authorizationHeader) => outcome;
    }

    private sealed class StubConfigMutationStore : IConfigMutationStore
    {
        public ConfigMutationResult NextUpdateResult { get; set; } = new(false, 409, "version_conflict", "conflict");
        public ConfigMutationResult NextRollbackResult { get; set; } = new(false, 404, "version_not_found", "not found");
        public IReadOnlyList<ConfigHistoryEntry> History { get; set; } = [];

        public Task<ConfigMutationResult> UpdateConfigAsync(RawGatewayConfig rawConfig, long expectedPreviousVersion, string updatedBy, CancellationToken cancellationToken) =>
            Task.FromResult(NextUpdateResult);

        public Task<IReadOnlyList<ConfigHistoryEntry>> GetHistoryAsync(int limit, CancellationToken cancellationToken) =>
            Task.FromResult(History);

        public Task<ConfigMutationResult> RollbackToVersionAsync(long targetVersion, string updatedBy, CancellationToken cancellationToken) =>
            Task.FromResult(NextRollbackResult);
    }

    private static List<RawLaneConfig> ValidLanes() =>
    [
        new RawLaneConfig("payments", 10, 1, true, "enforce", ["svc-payments-client"], [new RawRouteRule("POST", "/api/v1/payments")]),
        new RawLaneConfig("default", 2, 999, true, "enforce", [], [])
    ];

    [Fact]
    public async Task PriorityWaitQueue_Should_Reject_When_Disabled_Or_Cancelled()
    {
        var disabled = new PriorityWaitQueue(maxWaitMs: 0);
        Assert.False(disabled.IsEnabled);
        var r1 = await disabled.WaitForTurnAsync(1, 50, CancellationToken.None);
        Assert.False(r1.AcquiredSlot);
        Assert.False(r1.QueueFull);

        var enabled = new PriorityWaitQueue(maxWaitMs: 100, maxQueueSize: 4);
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var r2 = await enabled.WaitForTurnAsync(1, 50, cts.Token);
        Assert.False(r2.AcquiredSlot);
    }

    [Fact]
    public async Task PriorityWaitQueue_Should_FailFast_When_Full_And_Acquire_Within_Budget()
    {
        var queue = new PriorityWaitQueue(maxWaitMs: 120, maxQueueSize: 1, maxConcurrentWakeups: 1);

        var t1 = queue.WaitForTurnAsync(priority: 1, suggestedWaitMs: 50, CancellationToken.None);
        var t2 = queue.WaitForTurnAsync(priority: 3, suggestedWaitMs: 50, CancellationToken.None);

        var r2 = await t2;
        var r1 = await t1;

        Assert.True(r1.AcquiredSlot);
        Assert.True(r2.QueueFull);
        Assert.Equal(0, queue.CurrentDepth);
    }

    [Fact]
    public async Task InternalConfigController_Validate_Should_Enforce_RBAC_FailClosed_And_Validate_Invariants()
    {
        var emptyCfg = new ConfigurationBuilder().AddInMemoryCollection().Build();
        var store = new StubConfigMutationStore();

        // Fail-closed: sem CONFIG_ADMIN_CLIENT_IDS, nem mesmo svc-readonly-ops pode mutar config
        var failClosedCtrl = new InternalConfigController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-readonly-ops", null)),
            store,
            null,
            emptyCfg)
        { ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() } };

        var fcRes = Assert.IsType<ObjectResult>(await failClosedCtrl.ValidateConfigAsync(new ConfigValidateRequest(2, 25, 0, ValidLanes()), CancellationToken.None));
        Assert.Equal(StatusCodes.Status403Forbidden, fcRes.StatusCode);

        var cfg = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["CONFIG_ADMIN_CLIENT_IDS"] = "svc-config-admin"
        }).Build();

        var forbiddenCtrl = new InternalConfigController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-readonly-ops", null)),
            store,
            null,
            cfg)
        { ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() } };

        var forbidden = Assert.IsType<ObjectResult>(await forbiddenCtrl.ValidateConfigAsync(new ConfigValidateRequest(2, 25, 0, ValidLanes()), CancellationToken.None));
        Assert.Equal(StatusCodes.Status403Forbidden, forbidden.StatusCode);

        var adminCtrl = new InternalConfigController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-config-admin", null)),
            store,
            null,
            cfg)
        { ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() } };

        Assert.IsType<OkObjectResult>(await adminCtrl.ValidateConfigAsync(new ConfigValidateRequest(2, 25, 0, ValidLanes()), CancellationToken.None));
        Assert.IsType<BadRequestObjectResult>(await adminCtrl.ValidateConfigAsync(new ConfigValidateRequest(2, 10, 0, ValidLanes()), CancellationToken.None));
    }

    [Fact]
    public async Task InternalConfigController_Update_History_And_Rollback_Should_Return_Expected_Codes()
    {
        var cfg = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["CONFIG_ADMIN_CLIENT_IDS"] = "svc-config-admin"
        }).Build();
        var snapshot = SnapshotValidator.ValidateAndBuild(
            new RawGatewayConfig(2, "h2", 25, 0, ValidLanes(), 1, "svc-config-admin", "2026-12-26T10:00:00Z"),
            DateTimeOffset.UtcNow).Snapshot!;

        var store = new StubConfigMutationStore
        {
            NextUpdateResult = new ConfigMutationResult(true, 200, null, null, snapshot),
            NextRollbackResult = new ConfigMutationResult(true, 200, null, null, snapshot),
            History = [new ConfigHistoryEntry(1, null, 25, 0, "seed", "2026-12-25T00:00:00Z", "2026-12-25T00:00:00Z", 2)]
        };

        var ctrl = new InternalConfigController(
            new StubTokenValidator(new TokenValidationOutcome(true, "svc-config-admin", null)),
            store,
            null,
            cfg)
        { ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() } };

        var putRes = await ctrl.UpdateConfigAsync(new ConfigUpdateRequest(1, 2, 25, 0, ValidLanes()), CancellationToken.None);
        Assert.IsType<OkObjectResult>(putRes);

        var histRes = await ctrl.GetHistoryAsync(10, CancellationToken.None);
        Assert.IsType<OkObjectResult>(histRes);

        var rbRes = await ctrl.RollbackAsync(1, CancellationToken.None);
        Assert.IsType<OkObjectResult>(rbRes);

        store.NextUpdateResult = new ConfigMutationResult(false, 409, "version_conflict", "stale version");
        var conflict = Assert.IsType<ObjectResult>(await ctrl.UpdateConfigAsync(new ConfigUpdateRequest(1, 2, 25, 0, ValidLanes()), CancellationToken.None));
        Assert.Equal(StatusCodes.Status409Conflict, conflict.StatusCode);
    }
}
