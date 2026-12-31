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
    public async Task ChangedGenerationCanRetryEvenWhenStepDigestIsUnchanged()
    {
        Assert.Equal(ExecutionStatus.Failed, await Run());
        var live = await fixture.Client.GetAsync<ValkeyCluster>(Fixture.Key);
        live.Metadata.Generation = (live.Metadata.Generation ?? 0) + 1;
        var step = new DynamicConfigSetStep(Node(0, 0).Name, null, [new("timeout", "42")], false);
        var plan = new TransitionPlan("ConfigSync", [new ProjectFilesStep(null), step], [], 0, 0, false);
        Assert.Equal(live.Status!.Operation!.PlanDigest, plan.PlanDigest);
        Assert.Null(OperationStateMachine.PreviousFailure(new(live, Cluster()), plan));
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
