using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;
using static ValkeyCube.Execution.ExecutionStatus;

namespace ValkeyCube.Tests.Execution;

public class ReplicaPersistenceTests
{
    private static ObservedSentinelTopology Joining() => Sentinel(edit: m => m is { Tier: MemberTier.Core, MemberId: 1 }
        ? m.With(m.Runtime() with
        {
            Role = ObservedNodeRole.Primary,
            ReplicationOffset = Known(0L),
            KeyspaceEmpty = true,
            PrimaryEndpoint = null
        }) : m);

    private static FakeTransport RejectRewrite() => new()
    {
        Role = new RoleInfo.Primary(0, []),
        OnSend = command => command == "rewrite"
            ? throw new Resp3ServerException(new Resp3Value.SimpleError("ERR rewrite failed")) : Task.CompletedTask
    };

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task InterruptedAttachmentRetriesOnlyRewriteWithFreshIdentityAndLink(bool restart)
    {
        var f = new Fixture();
        var wire = RejectRewrite();
        var executor = new TransitionExecutor(f.State, wire);
        async Task<ExecutionSnapshot> Snapshot(ObservedSentinelTopology view) =>
            new(await f.Client.GetAsync<ValkeySentinel>(Fixture.Key), view);
        var snapshot = await Snapshot(Joining());
        var plan = Execute(snapshot.Plan(Now, new()), "ConfigSync");
        Assert.Equal(AmbiguousOutcomeAwaitingObservation, await executor.ExecuteAsync(snapshot, plan, f.Credentials, [], default));
        if (restart) executor = new(new(f.Client), wire);
        var linked = await Snapshot(Sentinel());
        Assert.Equal(AwaitingObservation, await executor.VerifyAsync(linked, new(), default));
        var changed = await Snapshot(Sentinel(edit: m => m.MemberId == 1 ? m with { PodUid = "replacement" } : m));
        Assert.Equal(AwaitingObservation, await executor.ResumeOrVerifyAsync(changed, new(), f.Credentials, default));
        Assert.Equal(PreconditionFailed, await executor.ResumeOrVerifyAsync(linked, new(), f.Credentials, default));
        Assert.Equal(["replicaof 10.0.0.1", "rewrite"], wire.Sent);
        wire.Role = null;
        Assert.Equal(AwaitingObservation, await executor.ResumeOrVerifyAsync(linked, new(), f.Credentials, default));
        Assert.Equal("Dispatched", (await f.Snapshot(false)).Operation!.Phase);
        wire.OnSend = null;
        Assert.Equal(Succeeded, await executor.ResumeOrVerifyAsync(linked, new(), f.Credentials, default));
        Assert.Equal("Succeeded", (await f.Snapshot(false)).Operation!.Phase);
        Assert.Equal(["replicaof 10.0.0.1", "rewrite", "rewrite", "rewrite"], wire.Sent);
    }

    [Fact]
    public async Task ColdRestoreCannotCompleteBeforeReplicaPersistenceRecovers()
    {
        var f = new Fixture(sentinel: new() { Bootstrap = new() { RestoreName = "restore" } });
        var wire = RejectRewrite();
        var coordinator = new PeripheralOperationCoordinator(new(f.State, wire));
        Assert.Equal(Succeeded, await coordinator.AcquireRestoreBarrierAsync(await f.Snapshot(false), "request", default));
        ColdRestoreInput input = new("restore", new(1, "backup", "source", Now, [new("0", "key", 1, "hash", "id", 1, [])]),
            new() { Bucket = "bucket" }, "prefix", "digest", "request");
        async Task<ExecutionStatus> Turn(ObservedSentinelTopology view) =>
            await coordinator.VerifyColdRestoreDiffAndCompleteAsync(new(await f.Client.GetAsync<ValkeySentinel>(Fixture.Key), view),
                input, f.Credentials, [], default);
        Assert.Equal(AmbiguousOutcomeAwaitingObservation, await Turn(Joining()));
        wire.Role = null;
        wire.OnSend = null;
        coordinator = new(new(new(f.Client), wire));
        Assert.Equal(ExecutionStatus.Blocked, await Turn(Sentinel()));
        Assert.Null((await f.Snapshot(false)).CompletedRestoreUid);
        Assert.Equal(["replicaof 10.0.0.1", "rewrite", "rewrite"], wire.Sent);
        Assert.Equal(Succeeded, await Turn(Sentinel()));
        Assert.Equal("request", (await f.Snapshot(false)).CompletedRestoreUid);
    }
}
