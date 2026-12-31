using ControllerRuntime.Client;
using k8s.Models;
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

public sealed class CoordinatorTests
{
    private readonly Fixture f = new();
    private readonly FakeTransport wire = new();
    private readonly CancellationToken ct = CancellationToken.None;
    private TransitionExecutor Executor => new(f.State, wire);
    private PeripheralOperationCoordinator Coordinator => new(Executor);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task BackupExcludesOtherWritersAndRejectsShift(bool cluster)
    {
        var before = await f.Snapshot(cluster);
        var (status, token) = await Coordinator.AcquireBackupBarrierAsync(before, "backup", false, ct);
        Assert.Equal(Succeeded, status);
        Assert.Equal(cluster ? 3 : 1, token!.Sources.Count);
        Assert.Equal("10.0.0.2", token.Sources[0].EndpointHost);
        var live = await f.Snapshot(cluster);
        Assert.Equal(token.OperationId, (await Coordinator.AcquireBackupBarrierAsync(live, "backup", false, ct)).Barrier?.OperationId);
        Assert.Equal(ExecutionStatus.Blocked, (await Coordinator.AcquireBackupBarrierAsync(live, "other", true, ct)).Status);
        Assert.Equal(ExecutionStatus.Blocked, await Coordinator.AcquireRestoreBarrierAsync(live, "restore", ct));
        Assert.Equal(ExecutionStatus.Blocked, (await Coordinator.ExecuteAclUserSyncAsync(live, "acl", f.Credentials, [], [], ct)).Status);
        Assert.Equal(ExecutionStatus.Blocked, await Executor.ExecuteAsync(live,
            new("ConfigSync", [new ProjectFilesStep(null)], [], 0, 0, false), f.Credentials, [], ct));
        ExecutionSnapshot after = cluster ?
            new(await f.Client.GetAsync<ValkeyCluster>(Fixture.Key), Cluster() with { MaxClusterEpoch = Known(12L) }) :
            new(await f.Client.GetAsync<ValkeySentinel>(Fixture.Key), Sentinel(1));
        Assert.Equal(ExecutionStatus.Failed, await Coordinator.VerifyAndReleaseBackupBarrierAsync(after, token, ct));
        Assert.Equal("Failed", (await f.Snapshot(cluster)).Operation!.Phase);
    }

    [Fact]
    public async Task ReplicaFallbackReadinessAndAbort()
    {
        var live = await f.Client.GetAsync<ValkeyCluster>(Fixture.Key);
        live.Spec!.Placement.Failback.MaxLagBytes = 99;
        var lag = Cluster(edit: m => m.With(m.Runtime() with { ReplicationLagBytes = Known(PeripheralOperationCoordinator.BackupLagLimitBytes + 1) }));
        foreach (var invalid in new[] { lag with { MaxClusterEpoch = Unknown<long>() },lag with { AssignedSlotCount = 1 },
            lag with { ConflictingSlots=[1] },lag with { Migrations=[new("m","move",[], "a","b","running",null,new Dictionary<string,string>())] } })
            Assert.Null((await Coordinator.AcquireBackupBarrierAsync(new(live, invalid), "id", true, ct)).Barrier);
        Assert.Null((await Coordinator.AcquireBackupBarrierAsync(new(live, lag), "id", false, ct)).Barrier);
        var token = (await Coordinator.AcquireBackupBarrierAsync(new(live, lag), "id", true, ct)).Barrier!;
        Assert.Equal("10.0.0.1", token.Sources[0].EndpointHost);
        Assert.Equal(Succeeded, await Coordinator.VerifyAndReleaseBackupBarrierAsync(await f.Snapshot(), token, ct));
        Assert.Equal(Succeeded, (await Coordinator.AcquireBackupBarrierAsync(await f.Snapshot(), "second", true, ct)).Status);
        Assert.Equal(PreconditionFailed, await Coordinator.AbortBackupBarrierAsync(await f.Snapshot(), "id", ct));
        Assert.Equal(Succeeded, await Coordinator.AbortBackupBarrierAsync(await f.Snapshot(), "second", ct));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RestoreAssignsOnlyMissingRangeThenAtomicallyCompletes(bool loseReply)
    {
        var fixture = new Fixture(new() { Bootstrap = new() { RestoreName = "restore" } });
        var coord = new PeripheralOperationCoordinator(new(fixture.State, wire));
        Assert.Equal(Succeeded, await coord.AcquireRestoreBarrierAsync(await fixture.Snapshot(), "request", ct));
        var full = Cluster();
        var projector = new WorkloadProjector(fixture.Client, (await fixture.Snapshot()).Target);
        foreach (var m in full.Shards.SelectMany(s => s.Members))
            await projector.ApplyMemberAsync(new(m.MemberId == 0 ? MemberRole.Primary : MemberRole.Replica, m.MemberId, 1, m.ShardId), fixture.Credentials, ct);
        var pods = (await fixture.Client.ListAsync<V1Pod>()).ToDictionary(p => p.Metadata.Name);
        ObservedClusterTopology Observed(bool ready) => Cluster(edit: m => m with
        {
            PodUid = pods[m.Name].Metadata.Uid,
            PodReady = ready || m.MemberId == 0
        });
        full = Observed(true);
        var shards = full.Shards.Select(s => new ShardBackupArtifact(s.ShardId.ToString(), "key", 1, "hash", "id", 1, s.Slots)).ToArray();
        ColdRestoreInput input = new("restore", new(ValkeyToolContract.ContractVersion, "backup", "source", Now,
            ValkeyToolContract.ClusterTopology, 3, shards), new() { Bucket = "bucket" }, "prefix", "digest", "request");
        var ledger = full.SlotsByNativeId.ToDictionary();
        ledger[Node(0, 0).Name] = [new(10, 5461)];
        var missing = full with
        {
            SlotsByNativeId = ledger,
            AssignedSlotCount = 16374,
            UnassignedSlotRanges = [new(0, 9)],
            Shards = full.Shards.Select(s => s.ShardId == 0 ? s with { Slots = [new(10, 5461)] } : s).ToArray()
        };
        async Task<ExecutionStatus> Verify(ObservedClusterTopology topology) =>
            await coord.VerifyColdRestoreDiffAndCompleteAsync(new(await fixture.Client.GetAsync<ValkeyCluster>(Fixture.Key), topology),
                input, fixture.Credentials, [], ct);
        Assert.Equal(PreconditionFailed, await Verify(missing)); // wire still reports the slots as owned
        Assert.Empty(wire.Sent);
        wire.Nodes = [];
        if (loseReply) wire.OnSend = _ => throw new IOException("lost add reply");
        Assert.Equal(loseReply ? AmbiguousOutcomeAwaitingObservation : AwaitingObservation, await Verify(missing));
        wire.OnSend = null;
        Assert.Equal("add 0-9", Assert.Single(wire.Sent));
        Assert.Null((await fixture.Snapshot()).CompletedRestoreUid);
        if (loseReply)
        {
            Assert.Equal("Dispatched", (await fixture.Snapshot()).Operation!.Phase);
            Assert.Equal(ExecutionStatus.Blocked, await Verify(Observed(false)));
            var waiting = (await fixture.Snapshot()).Operation!;
            Assert.Equal("Preparing", waiting.Phase);
            Assert.Null(waiting.CurrentStepId);
            coord = new(new(new(fixture.Client), wire));
        }
        Assert.Equal(Succeeded, await Verify(full));
        var live = await fixture.Snapshot();
        Assert.Equal("request", live.CompletedRestoreUid);
        Assert.Equal("Succeeded", live.Operation!.Phase);
        Assert.Equal(Succeeded, (await coord.AcquireBackupBarrierAsync(live, "backup", false, ct)).Status);
        Assert.Equal("request", (await fixture.Snapshot()).CompletedRestoreUid);
    }

    [Fact]
    public async Task AclReportsFailuresAndSkipsVoters()
    {
        wire.Unreachable = Node(null, 1).Name;
        var snapshot = await f.Snapshot(false);
        var disabled = new ApplicationUser(new() { Username = "disabled", Enabled = false, AclRules = ["+get"] }, "pw");
        var result = await Coordinator.ExecuteAclUserSyncAsync(snapshot, "revision", f.Credentials, [disabled],
            [new() { Username = "removed", AclRules = ["+get"] }, new() { Username = "stay", AclRules = ["+get"], DisconnectOnRevoke = false }], ct);
        Assert.Equal(ExecutionStatus.Failed, result.Status);
        Assert.Equal(2, result.Applied.Count);
        Assert.Equal(wire.Unreachable, Assert.Single(result.Failed));
        Assert.Equal(["acl", "kill removed", "kill disabled", "acl", "kill removed", "kill disabled"], wire.Sent);
        var acl = await f.Client.GetAsync<V1Secret>(new("ns", snapshot.Target.Names.Acl));
        Assert.Contains("user disabled off", System.Text.Encoding.UTF8.GetString(acl.Data["users.acl"]));
    }

    [Fact]
    public async Task SentinelRestoreNeedsConsensus()
    {
        var fixture = new Fixture(sentinel: new() { Bootstrap = new() { RestoreName = "restore" } });
        var coord = new PeripheralOperationCoordinator(new(fixture.State, wire));
        Assert.Equal(Succeeded, await coord.AcquireRestoreBarrierAsync(await fixture.Snapshot(false), "request", ct));
        ColdRestoreInput input = new("restore", new(ValkeyToolContract.ContractVersion, "backup", "source", Now,
            ValkeyToolContract.SentinelTopology, 1, [new("0", "key", 1, "hash", "id", 1, [])]),
            new() { Bucket = "bucket" }, "prefix", "digest", "request");
        var root = await fixture.Client.GetAsync<ValkeySentinel>(Fixture.Key);
        Assert.Equal(ExecutionStatus.Blocked, await coord.VerifyColdRestoreDiffAndCompleteAsync(
            new(root, Sentinel() with { ConsensusPrimaryMember = Unknown<string>() }), input, fixture.Credentials, [], ct));
        Assert.Null((await fixture.Snapshot(false)).CompletedRestoreUid);
        Assert.Equal(Succeeded, await coord.VerifyColdRestoreDiffAndCompleteAsync(
            await fixture.Snapshot(false), input, fixture.Credentials, [], ct));
        Assert.Equal("request", (await fixture.Snapshot(false)).CompletedRestoreUid);
    }

    [Fact]
    public async Task SeparateExecutorInstancesSerializeOnTargetUid()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        wire.OnSend = async _ => { started.SetResult(); await resume.Task; };
        var m = Node(0, 0);
        var action = Executor.ExecuteAsync(await f.Snapshot(), new("ConfigSync", [new AclLoadStep(m.Name, m.Name)], [], 3, 2, false),
            f.Credentials, [], ct);
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var other = new PeripheralOperationCoordinator(new(new(f.Client), wire));
        var backup = other.AcquireBackupBarrierAsync(await f.Snapshot(), "other", false, ct);
        try
        {
            Assert.False(backup.IsCompleted);
            Assert.Equal(Succeeded, (await other.AcquireBackupBarrierAsync(await f.Snapshot(false), "separate", false, ct)).Status);
        }
        finally { resume.SetResult(); }
        Assert.Equal(Succeeded, await action);
        Assert.Equal(ExecutionStatus.Blocked, (await backup).Status);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RestartVerifiesPersistedBarrierEvenWhenSourceCannotBeReacquired(bool shifted)
    {
        var root = await f.Client.GetAsync<ValkeyCluster>(Fixture.Key);
        var limit = PeripheralOperationCoordinator.BackupLagLimitBytes;
        var before = Cluster(edit: m => m.With(m.Runtime() with { ReplicationLagBytes = Known(limit) }));
        var token = (await Coordinator.AcquireBackupBarrierAsync(new(root, before), "capture", false, ct)).Barrier!;
        var source = token.ShardSources[0];
        var replica = Node(0, 1);
        Assert.Equal("0", source.ShardId);
        Assert.Equal(replica.Name, source.MemberName);
        Assert.Equal(replica.PvcName, source.PvcName);
        Assert.Equal(replica.PvcUid, source.PvcUid);

        var restarted = new PeripheralOperationCoordinator(new(new(f.Client), wire));
        var lagging = Cluster(edit: m => m.With(m.Runtime() with { ReplicationLagBytes = Known(limit + 1) }));
        var after = new ExecutionSnapshot(await f.Client.GetAsync<ValkeyCluster>(Fixture.Key),
            shifted ? lagging with { MaxClusterEpoch = Known(11L) } : lagging);
        Assert.Null((await restarted.AcquireBackupBarrierAsync(after, "capture", false, ct)).Barrier);
        Assert.Equal(PreconditionFailed, await restarted.VerifyAndReleaseBackupBarrierAsync(after, "other", ct));
        Assert.Equal(shifted ? ExecutionStatus.Failed : Succeeded,
            await restarted.VerifyAndReleaseBackupBarrierAsync(after, "capture", ct));
        Assert.Equal(shifted ? "Failed" : "Succeeded", (await f.Snapshot()).Operation!.Phase);
        Assert.Equal(Succeeded, await restarted.AcquireRestoreBarrierAsync(await f.Snapshot(), "next", ct));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SentinelBackupRejectsUncertainHealthAndSameNameRestart(bool podReplaced)
    {
        var before = await f.Client.GetAsync<ValkeySentinel>(Fixture.Key);
        foreach (var health in new[] { TopologyHealthVerdict.Unknown, TopologyHealthVerdict.RecoveryRequired })
            Assert.Null((await Coordinator.AcquireBackupBarrierAsync(new(before, Sentinel() with { Health = health }), "id", true, ct)).Barrier);
        Assert.Equal(Succeeded, (await Coordinator.AcquireBackupBarrierAsync(await f.Snapshot(false), "id", false, ct)).Status);
        var after = Sentinel(edit: m => m.Runtime().Role != ObservedNodeRole.Primary ? m :
            podReplaced ? m with { PodUid = "replacement" } : m.With(m.Runtime() with { RunId = "restart" }));
        Assert.Equal(ExecutionStatus.Failed, await Coordinator.VerifyAndReleaseBackupBarrierAsync(
            new(await f.Client.GetAsync<ValkeySentinel>(Fixture.Key), after), "id", ct));
        Assert.Equal("Failed", (await f.Snapshot(false)).Operation!.Phase);
    }

    [Fact]
    public async Task RestoreAbortRequiresOwnerAndReleasesBarrier()
    {
        Assert.Equal(Succeeded, await Coordinator.AcquireRestoreBarrierAsync(await f.Snapshot(), "request", ct));
        var live = await f.Snapshot();
        Assert.Equal(PreconditionFailed, await Coordinator.AbortRestoreBarrierAsync(live, "other", "wrong", ct));
        Assert.Equal(Succeeded, await Coordinator.AbortRestoreBarrierAsync(live, "request", "cancelled", ct));
        var after = await f.Snapshot();
        Assert.Equal("Failed", after.Operation!.Phase);
        Assert.Equal("cancelled", after.Operation.Message);
        Assert.Null(after.CompletedRestoreUid);
        Assert.Equal(Succeeded, (await Coordinator.AcquireBackupBarrierAsync(after, "next", true, ct)).Status);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AclRetriesAfterLoadDisconnectOrFinalStatusConflict(bool drop)
    {
        wire.OnSend = async command =>
        {
            Assert.Equal("acl", command);
            if (drop) throw new IOException("lost reply");
            wire.OnSend = null;
            await f.PatchClusterStatusAsync();
        };
        var result = await Coordinator.ExecuteAclUserSyncAsync(await f.Snapshot(), "rev", f.Credentials, [], [], ct);
        Assert.Equal(AmbiguousOutcomeAwaitingObservation, result.Status);
        Assert.Equal(drop ? 1 : 6, wire.Sent.Count);
        var latest = await f.Client.GetAsync<ValkeyCluster>(Fixture.Key);
        var active = latest.Status!.Operation!;
        Assert.Equal("Dispatched", active.Phase);
        Assert.NotNull(active.DeadlineAt);
        var drifted = Cluster(edit: m => m.With(m.Runtime() with { AclDrifted = true }));
        var retry = new ExecutionSnapshot(latest, drifted);
        var restarted = new PeripheralOperationCoordinator(new(new(f.Client), wire));
        Assert.Equal(ExecutionStatus.Blocked, (await restarted.ExecuteAclUserSyncAsync(retry, "other", f.Credentials, [], [], ct)).Status);
        wire.OnSend = null;
        result = await restarted.ExecuteAclUserSyncAsync(retry, "rev", f.Credentials, [], [], ct);
        Assert.Equal(Succeeded, result.Status);
        Assert.Equal(6, result.Applied.Count);
        Assert.Equal("Succeeded", (await f.Snapshot()).Operation!.Phase);
        Assert.Equal(Succeeded, await restarted.AcquireRestoreBarrierAsync(await f.Snapshot(), "next", ct));
    }

    [Fact]
    public async Task TopologyReleasesAbandonedAclAtDeadline()
    {
        wire.OnSend = _ => throw new IOException();
        var coord = new PeripheralOperationCoordinator(new(f.State, wire, TimeSpan.Zero));
        await coord.ExecuteAclUserSyncAsync(await f.Snapshot(), "abandoned", f.Credentials, [], [], ct);
        var latest = await f.Snapshot();
        Assert.Equal(latest.Operation!.StartedAt!.Value, latest.Operation.DeadlineAt!.Value, TimeSpan.FromSeconds(1));
        Assert.Equal(Succeeded, await new TransitionExecutor(new(f.Client), wire).VerifyAsync(latest, new(), ct));
        Assert.Equal("Failed", (await f.Snapshot()).Operation!.Phase);
        Assert.Equal(Succeeded, await Coordinator.AcquireRestoreBarrierAsync(await f.Snapshot(), "next", ct));
    }

    [Fact]
    public async Task RetryOnlyReloadsDriftedMembersUnlessRevoking()
    {
        var coord = Coordinator;
        Assert.Equal(Succeeded, (await coord.ExecuteAclUserSyncAsync(await f.Snapshot(), "same", f.Credentials, [], [], ct)).Status);
        wire.Sent.Clear();
        var lagging = Cluster(edit: m => m.With(m.Runtime() with { AclDrifted = m.MemberId == 1 }));
        var snapshot = new ExecutionSnapshot(await f.Client.GetAsync<ValkeyCluster>(Fixture.Key), lagging);
        var result = await coord.ExecuteAclUserSyncAsync(snapshot, "same", f.Credentials, [], [], ct);
        Assert.Equal(Succeeded, result.Status);
        Assert.Equal(6, result.Applied.Count);
        Assert.Equal(["acl", "acl", "acl"], wire.Sent);

        wire.Sent.Clear();
        result = await coord.ExecuteAclUserSyncAsync(await f.Snapshot(), "same", f.Credentials, [],
            [new() { Username = "removed", AclRules = ["+get"] }], ct);
        Assert.Equal(Succeeded, result.Status);
        Assert.Equal(6, wire.Sent.Count(x => x == "acl"));
        Assert.Equal(6, wire.Sent.Count(x => x == "kill removed"));
    }

    [Fact]
    public async Task ConvergedAclAllowsNewRevisionAndExcludesTerminatingMembersAndOrphans()
    {
        wire.OnSend = _ => throw new IOException();
        await Coordinator.ExecuteAclUserSyncAsync(await f.Snapshot(false), "old", f.Credentials, [], [], ct);
        wire.OnSend = null;
        wire.Sent.Clear();
        var topology = Sentinel(edit: m => m.MemberId == 2 ? m with { PodTerminating = true } : m) with
        {
            Orphans = [Node(null, 3)]
        };
        var result = await Coordinator.ExecuteAclUserSyncAsync(
            new(await f.Client.GetAsync<ValkeySentinel>(Fixture.Key), topology), "new", f.Credentials, [],
            [new() { Username = "removed", AclRules = ["+get"] }], ct);
        Assert.Equal(Succeeded, result.Status);
        Assert.Equal([Node(null, 0).Name, Node(null, 1).Name], result.Applied);
        Assert.Equal(["acl", "kill removed", "acl", "kill removed"], wire.Sent);
    }
}
