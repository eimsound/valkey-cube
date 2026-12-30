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
        var lag = Cluster(edit: m => m.With(m.Runtime() with { ReplicationLagBytes = Known(100L) }));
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

    [Fact]
    public async Task RestoreAssignsOnlyMissingRangeThenAtomicallyCompletes()
    {
        var fixture = new Fixture(new() { Bootstrap = new() { RestoreName = "restore" } });
        var coord = new PeripheralOperationCoordinator(new(fixture.State, wire));
        Assert.Equal(Succeeded, await coord.AcquireRestoreBarrierAsync(await fixture.Snapshot(), "request", ct));
        var full = Cluster();
        var projector = new WorkloadProjector(fixture.Client, (await fixture.Snapshot()).Target);
        foreach (var m in full.Shards.SelectMany(s => s.Members))
            await projector.ApplyMemberAsync(new(m.MemberId == 0 ? MemberRole.Primary : MemberRole.Replica, m.MemberId, 1, m.ShardId), fixture.Credentials, ct);
        var shards = full.Shards.Select(s => new ShardBackupArtifact(s.ShardId.ToString(), "key", 1, "hash", "id", 1, s.Slots)).ToArray();
        ColdRestoreInput input = new("restore", new(1, "backup", "source", Now, shards), new() { Bucket = "bucket" }, "prefix", "digest", "request");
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
        Assert.Equal(AwaitingObservation, await Verify(missing));
        Assert.Equal("add 0-9", Assert.Single(wire.Sent));
        Assert.Null((await fixture.Snapshot()).CompletedRestoreUid);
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
        ColdRestoreInput input = new("restore", new(1, "backup", "source", Now, [new("0", "key", 1, "hash", "id", 1, [])]),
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
}
