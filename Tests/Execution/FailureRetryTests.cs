using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Tests.Controllers;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Execution;

public sealed class FailureRetryTests
{
    private readonly Fixture fixture = new();
    private readonly FakeTimeProvider clock = new();
    private readonly FakeTransport wire = new()
    {
        OnSend = _ => throw new Resp3ServerException(new Resp3Value.SimpleError("ERR secret value"))
    };

    private async Task<ExecutionStatus> Run(string value = "42", string kind = "ConfigSync", bool cluster = true)
    {
        var member = Node(cluster ? 0 : null, 0);
        var step = new DynamicConfigSetStep(member.Name, null, [new("timeout", value)], false);
        var plan = new TransitionPlan(kind, [new ProjectFilesStep(null), step], [], 0, 0, false);
        var executor = new TransitionExecutor(new(fixture.Client, clock), wire);
        return await executor.ExecuteAsync(await fixture.Snapshot(cluster), plan, fixture.Credentials, [], default);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RetryPersistsAcrossRestartAndStopsGrowingAtFiveMinutes(bool cluster)
    {
        int attempt = 0;
        foreach (int delay in new[] { 5, 10, 20, 40, 80, 160, 300, 300 })
        {
            Assert.Equal(ExecutionStatus.Failed, await Run(cluster: cluster));
            var failed = await fixture.Snapshot(cluster);
            Assert.Equal(++attempt, failed.Operation!.Attempt);
            Assert.Equal("Failed", failed.Operation.Phase);
            Assert.Contains("CONFIG SET timeout", failed.Operation.Message);
            Assert.DoesNotContain("secret", failed.Operation.Message);
            clock.Advance(delay - 1);
            Assert.Equal(ExecutionStatus.Blocked, await Run(cluster: cluster));
            Assert.Equal(failed.Version, (await fixture.Snapshot(cluster)).Version);
            Assert.Equal(attempt, wire.Opened);
            clock.Advance(1);
        }
        wire.OnSend = null;
        Assert.Equal(ExecutionStatus.Succeeded, await Run(cluster: cluster));
        wire.OnSend = _ => throw new IOException("secret");
        Assert.Equal(ExecutionStatus.AmbiguousOutcomeAwaitingObservation, await Run(cluster: cluster));
        Assert.Equal("Dispatched", (await fixture.Snapshot(cluster)).Operation!.Phase);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task IndependentOperationsPreserveRetriesAndRestoreMarkerUntilMatchingSuccess(bool cluster)
    {
        var state = new OperationStateMachine(fixture.Client, clock);
        var cursor = new OperationStateMachine.Cursor(state, await fixture.Snapshot(cluster));
        await cursor.SaveAsync(null, default, "restored");
        Assert.Equal(ExecutionStatus.Failed, await Run(cluster: cluster));
        var failure = (await fixture.Snapshot(cluster)).Operation!;
        clock.Advance(2);

        var reject = wire.OnSend;
        wire.OnSend = null;
        var coordinator = new PeripheralOperationCoordinator(new(state, wire));
        var acl = await coordinator.ExecuteAclUserSyncAsync(await fixture.Snapshot(cluster), "user",
            fixture.Credentials, [], [], default);
        Assert.Equal(ExecutionStatus.Succeeded, acl.Status);
        var live = await fixture.Snapshot(cluster);
        Assert.Equal("AclSync", live.Operation!.Kind);
        Assert.Equal(failure.UpdatedAt, Assert.Single(live.TopologyRetries).UpdatedAt);
        Assert.Equal(ExecutionStatus.Blocked, await Run(cluster: cluster));
        Assert.Equal(live.Version, (await fixture.Snapshot(cluster)).Version);

        var (status, barrier) = await coordinator.AcquireBackupBarrierAsync(live, "backup", false, default);
        Assert.Equal(ExecutionStatus.Succeeded, status);
        Assert.Equal(ExecutionStatus.Succeeded, await coordinator.VerifyAndReleaseBackupBarrierAsync(
            await fixture.Snapshot(cluster), barrier!, default));
        wire.OnSend = reject;
        Assert.Equal(ExecutionStatus.Failed, await Run(kind: "RollingUpgrade", cluster: cluster));
        Assert.Equal(ExecutionStatus.Blocked, await Run(cluster: cluster));
        clock.Advance(3);
        Assert.Equal(ExecutionStatus.Failed, await Run(cluster: cluster));
        live = await fixture.Snapshot(cluster);
        Assert.Equal(2, live.Operation!.Attempt);
        Assert.Equal(2, live.TopologyRetries.Count());
        clock.Advance(10);
        wire.OnSend = null;
        Assert.Equal(ExecutionStatus.Succeeded, await Run(cluster: cluster));
        live = await fixture.Snapshot(cluster);
        Assert.Equal("restored", live.CompletedRestoreUid);
        Assert.Equal("RollingUpgrade", Assert.Single(live.TopologyRetries).Kind);

        wire.OnSend = reject;
        Assert.Equal(ExecutionStatus.Failed, await Run(cluster: cluster));
        Assert.Equal(1, (await fixture.Snapshot(cluster)).Operation!.Attempt);
    }

    [Fact]
    public async Task LegacyFailureSurvivesLostAclReplyAndExpiry()
    {
        Assert.Equal(ExecutionStatus.Failed, await Run());
        var root = await fixture.Client.GetAsync<ValkeyCluster>(Fixture.Key);
        root.Status!.TopologyRetries = null;
        await fixture.Client.Status().UpdateAsync(root);
        var legacy = await fixture.Snapshot();
        var executor = new TransitionExecutor(new(fixture.Client, clock), wire, TimeSpan.FromSeconds(2));
        var coordinator = new PeripheralOperationCoordinator(executor);
        var reject = wire.OnSend;
        wire.OnSend = _ => throw new IOException("lost ACL reply");
        var acl = await coordinator.ExecuteAclUserSyncAsync(legacy, "user", fixture.Credentials, [], [], default);
        Assert.Equal(ExecutionStatus.AmbiguousOutcomeAwaitingObservation, acl.Status);
        var active = await fixture.Snapshot();
        Assert.Equal("Dispatched", active.Operation!.Phase);
        Assert.Equal(legacy.Operation!.Id, Assert.Single(active.TopologyRetries).Id);
        clock.Advance(2);
        var restarted = new TransitionExecutor(new(fixture.Client, clock), wire);
        Assert.Equal(ExecutionStatus.Succeeded, await restarted.VerifyAsync(active, new(), default));
        Assert.Equal(ExecutionStatus.Blocked, await Run());
        clock.Advance(3);
        wire.OnSend = reject;
        Assert.Equal(ExecutionStatus.Failed, await Run());
        Assert.Equal(2, (await fixture.Snapshot()).Operation!.Attempt);
    }

    [Fact]
    public async Task NewPlanAndDifferentOperationAreEligibleImmediately()
    {
        Assert.Equal(ExecutionStatus.Failed, await Run());
        Assert.Equal(ExecutionStatus.Failed, await Run("43"));
        Assert.Equal(1, (await fixture.Snapshot()).Operation!.Attempt);
        wire.OnSend = null;
        Assert.Equal(ExecutionStatus.Succeeded, await Run("43", "RollingUpgrade"));
        Assert.Equal(3, wire.Opened);
    }

    [Fact]
    public async Task AmbiguousRetryRemainsDispatchedAfterDeadline()
    {
        Assert.Equal(ExecutionStatus.Failed, await Run());
        clock.Advance(5);
        wire.OnSend = _ => throw new IOException("lost response");
        Assert.Equal(ExecutionStatus.AmbiguousOutcomeAwaitingObservation, await Run());
        var dispatched = await fixture.Snapshot();
        Assert.Equal("Dispatched", dispatched.Operation!.Phase);
        Assert.Equal(1, Assert.Single(dispatched.TopologyRetries).Attempt);
        clock.Advance(301);
        Assert.Equal(ExecutionStatus.Blocked, await Run());
        Assert.Equal(dispatched.Version, (await fixture.Snapshot()).Version);
        Assert.Equal(2, wire.Sent.Count);
    }

    [Fact]
    public async Task RetryRequiresSameTargetGenerationPlanAndStepAfterAclSync()
    {
        Assert.Equal(ExecutionStatus.Failed, await Run());
        wire.OnSend = null;
        var coordinator = new PeripheralOperationCoordinator(new(new(fixture.Client, clock), wire));
        var acl = await coordinator.ExecuteAclUserSyncAsync(await fixture.Snapshot(), "user",
            fixture.Credentials, [], [], default);
        Assert.Equal(ExecutionStatus.Succeeded, acl.Status);
        var live = await fixture.Client.GetAsync<ValkeyCluster>(Fixture.Key);
        var step = new DynamicConfigSetStep(Node(0, 0).Name, null, [new("timeout", "42")], false);
        var plan = new TransitionPlan("ConfigSync", [new ProjectFilesStep(null), step], [], 0, 0, false);
        Assert.NotNull(OperationStateMachine.PreviousFailure(new(live, Cluster()), plan));
        var changed = live.DeepCopy();
        changed.Metadata.Generation = (live.Metadata.Generation ?? 0) + 1;
        Assert.Null(OperationStateMachine.PreviousFailure(new(changed, Cluster()), plan));
        changed = live.DeepCopy();
        changed.Metadata.Uid = "recreated";
        Assert.Null(OperationStateMachine.PreviousFailure(new(changed, Cluster()), plan));
        changed = live.DeepCopy();
        Assert.Single(changed.Status!.TopologyRetries!).CurrentStepId = "other";
        Assert.Null(OperationStateMachine.PreviousFailure(new(changed, Cluster()), plan));
        var replacement = step with { ExpectedNativeOrRunId = "replacement" };
        var newPlan = new TransitionPlan("ConfigSync", [new ProjectFilesStep(null), replacement], [], 0, 0, false);
        Assert.Null(OperationStateMachine.PreviousFailure(new(live, Cluster()), newPlan));
    }

    [Fact]
    public void UntrustedArgumentsAndEarlierStatusTextAreNeverForwarded()
    {
        var step = new DynamicConfigSetStep(Node(0, 0).Name, null, [new("secret-key", "secret-value")], false);
        var plan = new TransitionPlan("ConfigSync", [step], [], 0, 0, false);
        var error = new Resp3ServerException(new Resp3Value.SimpleError("NOPERM secret-value"));
        var message = TransitionFailure.Describe(step, ExecutionStatus.Failed, error);
        Assert.Contains("NOPERM", message);
        Assert.DoesNotContain("secret", message);
        var replayed = TransitionFailure.FromCheckpoint(plan, new() { CurrentStepId = step.StepId, Message = "secret" });
        Assert.Contains("CONFIG SET", replayed);
        Assert.DoesNotContain("secret", replayed);
    }

    [Fact]
    public async Task PreflightFailureBacksOffAndDoesNotEchoCredentials()
    {
        wire.OnConnect = () => throw new Resp3ServerException(new Resp3Value.SimpleError("WRONGPASS secret"));
        Assert.Equal(ExecutionStatus.Failed, await Run());
        Assert.Equal(ExecutionStatus.Blocked, await Run());
        Assert.Equal(1, wire.Opened);
        Assert.Empty(wire.Sent);
        var message = (await fixture.Snapshot()).Operation!.Message;
        Assert.Contains("authentication", message);
        Assert.DoesNotContain("secret", message);
    }
}
