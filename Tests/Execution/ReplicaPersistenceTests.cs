using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Tests.Controllers;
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

    private static ColdRestoreInput RestoreInput() => new("restore", new(ValkeyToolContract.ContractVersion, "backup", "source", Now,
            ValkeyToolContract.SentinelTopology, 1, [new("0", "key", 1, "hash", "id", 1, [])]),
        new() { Bucket = "bucket" }, "prefix", "digest", "request");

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
        var recovery = new Recovery(restore: true);
        await recovery.DispatchAsync();
        recovery.Wire.OnSend = null;
        Assert.Equal(ExecutionStatus.Blocked, await recovery.VerifyAsync());
        Assert.Null((await recovery.Target.Snapshot(false)).CompletedRestoreUid);
        Assert.Equal(["replicaof 10.0.0.1", "rewrite", "rewrite"], recovery.Wire.Sent);
        Assert.Equal(Succeeded, await recovery.VerifyAsync());
        Assert.Equal("request", (await recovery.Target.Snapshot(false)).CompletedRestoreUid);
    }

    private sealed class Recovery(bool restore)
    {
        internal readonly FakeTimeProvider Clock = new();
        internal readonly FakeTransport Wire = RejectRewrite();
        internal readonly Fixture Target = new(sentinel: restore ? new() { Bootstrap = new() { RestoreName = "restore" } } : new());

        internal async Task DispatchAsync()
        {
            var executor = new TransitionExecutor(new(Target.Client, Clock), Wire, TimeSpan.FromSeconds(10));
            var coordinator = new PeripheralOperationCoordinator(executor);
            if (restore)
                Assert.Equal(Succeeded, await coordinator.AcquireRestoreBarrierAsync(await Target.Snapshot(false), "request", default));
            var snapshot = new ExecutionSnapshot(await Target.Client.GetAsync<ValkeySentinel>(Fixture.Key), Joining());
            var status = restore
                ? await coordinator.VerifyColdRestoreDiffAndCompleteAsync(snapshot, RestoreInput(), Target.Credentials, [], default)
                : await executor.ExecuteAsync(snapshot, Execute(snapshot.Plan(Clock.GetUtcNow(), new()), "ConfigSync"),
                    Target.Credentials, [], default);
            Assert.Equal(AmbiguousOutcomeAwaitingObservation, status);
            Wire.Role = null;
        }

        // Rebuild from the durable checkpoint each turn, without the dispatch cache.
        internal async Task<ExecutionStatus> VerifyAsync(CancellationToken ct = default)
        {
            var snapshot = await Target.Snapshot(false);
            var executor = new TransitionExecutor(new(Target.Client, Clock), Wire);
            return restore
                ? await new PeripheralOperationCoordinator(executor).VerifyColdRestoreDiffAndCompleteAsync(
                    snapshot, RestoreInput(), Target.Credentials, [], ct)
                : await executor.ResumeOrVerifyAsync(snapshot, new(), Target.Credentials, ct);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PersistentRejectionStopsAtOriginalDeadline(bool restore)
    {
        var recovery = new Recovery(restore);
        await recovery.DispatchAsync();
        recovery.Clock.Advance(9);
        Assert.Equal(AwaitingObservation, await recovery.VerifyAsync());
        recovery.Clock.Advance(1);
        var linked = await recovery.Target.Snapshot(false);
        Blocked(linked.Plan(recovery.Clock.GetUtcNow(), new()), PlanBlockKind.VerificationTimedOut);
        int connections = recovery.Wire.Opened;
        Assert.Equal(restore ? ExecutionStatus.Blocked : AwaitingObservation, await recovery.VerifyAsync());
        Assert.Equal(connections, recovery.Wire.Opened);
        Assert.Equal(["replicaof 10.0.0.1", "rewrite", "rewrite"], recovery.Wire.Sent);
        var stillPending = await recovery.Target.Snapshot(false);
        Assert.Equal("Dispatched", stillPending.Operation!.Phase);
        Assert.Null(stillPending.CompletedRestoreUid);
    }

    [Fact]
    public async Task ExpiryDuringPreflightPreventsRewrite()
    {
        var recovery = new Recovery(restore: false);
        await recovery.DispatchAsync();
        recovery.Wire.OnConnect = () =>
        {
            recovery.Clock.Advance(10);
            return Task.CompletedTask;
        };
        Assert.Equal(AwaitingObservation, await recovery.VerifyAsync());
        Assert.Equal(["replicaof 10.0.0.1", "rewrite"], recovery.Wire.Sent);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task InterruptedVerificationRetainsCheckpointAndRetriesOnlyRewrite(bool restore)
    {
        var recovery = new Recovery(restore);
        await recovery.DispatchAsync();
        var wire = recovery.Wire;
        wire.OnConnect = () => throw new IOException();
        Assert.Equal(AwaitingObservation, await recovery.VerifyAsync());
        wire.OnConnect = () => throw new OperationCanceledException();
        Assert.Equal(AwaitingObservation, await recovery.VerifyAsync());
        wire.OnConnect = null;
        wire.OnSend = _ => throw new AmbiguousCommandOutcomeException(new IOException());
        Assert.Equal(AmbiguousOutcomeAwaitingObservation, await recovery.VerifyAsync());
        var pending = await recovery.Target.Snapshot(false);
        Assert.Equal("Dispatched", pending.Operation!.Phase);
        Assert.Null(pending.CompletedRestoreUid);
        wire.OnSend = null;
        if (restore) Assert.Equal(ExecutionStatus.Blocked, await recovery.VerifyAsync());
        Assert.Equal(Succeeded, await recovery.VerifyAsync());
        Assert.Equal(["replicaof 10.0.0.1", "rewrite", "rewrite", "rewrite"], wire.Sent);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task CallerCancellationPropagatesAndLeavesDispatchFenced(bool restore, bool duringSend)
    {
        var recovery = new Recovery(restore);
        await recovery.DispatchAsync();
        using var caller = new CancellationTokenSource();
        Task Cancel()
        {
            caller.Cancel();
            throw new AmbiguousCommandOutcomeException(new OperationCanceledException(caller.Token));
        }
        if (duringSend) recovery.Wire.OnSend = _ => Cancel();
        else recovery.Wire.OnConnect = Cancel;
        var cancelled = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => recovery.VerifyAsync(caller.Token));
        Assert.Equal(caller.Token, cancelled.CancellationToken);
        Assert.Equal("Dispatched", (await recovery.Target.Snapshot(false)).Operation!.Phase);
        Assert.Equal(duringSend ? ["replicaof 10.0.0.1", "rewrite", "rewrite"] : ["replicaof 10.0.0.1", "rewrite"],
            recovery.Wire.Sent);
    }
}
