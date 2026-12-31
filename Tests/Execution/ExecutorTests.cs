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

public sealed class ExecutorTests
{
    private readonly Fixture f = new();
    private readonly FakeTransport wire = new();
    private readonly CancellationToken ct = CancellationToken.None;
    private static readonly ObservedMember P = Node(0, 0), R = Node(0, 1), T = Node(1, 0), V = Node(null, 0, MemberTier.Sentinel);
    private static readonly ControlledClusterFailoverStep Promote = new(R.Name, R.Name, P.Name, P.Name, 10);
    private static readonly ClusterMigrateSlotsStep Move = new(P.Name, P.Name, T.Name, T.Name, [new(0, 9)], 10);
    private static readonly ControlledSentinelFailoverStep Elect = new(V.Name, V.Name, "mymaster", Node(null, 0).Name);
    private TransitionExecutor Executor => new(f.State, wire);
    private Task<ExecutionStatus> Run(ExecutionSnapshot snapshot, params TransitionStep[] steps) =>
        Executor.ExecuteAsync(snapshot, new("RollingUpgrade", steps, [], 3, 2, false), f.Credentials, [], ct);

    [Fact]
    public async Task StaleVersionAndStaleExpectationsNeverReachWire()
    {
        var old = await f.Snapshot();
        var stale = Promote with { Expectations = [new(R.Name, R.Name, R.Runtime().RunId, "other", R.PodAddress, R.PvcUid)] };
        Assert.Equal(PreconditionFailed, await Run(old, stale));
        Assert.Null((await f.Snapshot()).Operation);
        var cursor = new OperationStateMachine.Cursor(f.State, old);
        await cursor.SaveAsync(cursor.Start("BackupBarrier", "uid"), ct);
        Assert.Equal(PreconditionFailed, await Run(old, Promote));
        Assert.Equal(0, wire.Opened);
        Assert.Equal("BackupBarrier", (await f.Snapshot()).Operation?.Kind);
    }

    [Theory]
    [InlineData("native")]
    [InlineData("run")]
    [InlineData("loading")]
    [InlineData("epoch")]
    [InlineData("primary")]
    [InlineData("tilt")]
    [InlineData("voter")]
    [InlineData("sentinel-primary")]
    [InlineData("migration")]
    [InlineData("owns-slots")]
    public async Task RejectUnsafePreflight(string failure)
    {
        TransitionStep step = Promote;
        switch (failure)
        {
            case "native": wire.Native = "wrong"; break;
            case "run": wire.Run = "wrong"; break;
            case "loading": wire.Loading = true; break;
            case "epoch": wire.Epoch++; break;
            case "primary": step = Promote with { ExpectedPrimaryNativeId = "wrong" }; break;
            case "tilt": step = Elect; wire.Tilt = true; break;
            case "voter": step = Elect; wire.Native = "wrong"; break;
            case "sentinel-primary": step = Elect with { CurrentPrimaryMember = Node(null, 1).Name }; break;
            case "migration": step = Move; wire.Epoch++; break;
            case "owns-slots": step = new ClusterReplicateStep(P.Name, P.Name, T.Name, T.Name); break;
        }
        Assert.Equal(PreconditionFailed, await Run(await f.Snapshot(step is not ControlledSentinelFailoverStep), step));
        Assert.Empty(wire.Sent);
        Assert.Equal(1, wire.Disposed);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task LostResponseLocksAndCannotReplay(bool move, bool timeout)
    {
        TransitionStep step = move ? Move : Promote;
        wire.OnSend = _ => throw (timeout ? (Exception)new OperationCanceledException() : new AmbiguousCommandOutcomeException(new IOException()));
        Assert.Equal(AmbiguousOutcomeAwaitingObservation, await Run(await f.Snapshot(), step));
        Assert.Equal(1, wire.Disposed);
        var latest = await f.Snapshot();
        var op = latest.Operation!;
        Assert.Equal("Dispatched", op.Phase);
        Assert.Equal(step.StepId, op.CurrentStepId);
        Assert.NotNull(op.DeadlineAt);
        Assert.Same(step, f.State.TryGetDispatchedStep(latest.Target.Uid, op));
        var restarted = new OperationStateMachine(f.Client);
        Assert.Null(restarted.TryGetDispatchedStep(latest.Target.Uid, op));
        Assert.Equal(AwaitingObservation, await new TransitionExecutor(restarted, wire).VerifyAsync(latest, new(), ct));
        Assert.Equal(ExecutionStatus.Blocked, await Run(latest, step));
        Assert.Single(wire.Sent);
    }

    [Fact]
    public async Task PostDispatchConflictDoesNotUnlock()
    {
        wire.OnSend = async _ =>
        {
            var live = await f.Snapshot();
            var op = live.Operation!;
            op.Message = "changed";
            await new OperationStateMachine.Cursor(f.State, live).SaveAsync(op, ct);
        };
        Assert.Equal(AmbiguousOutcomeAwaitingObservation, await Run(await f.Snapshot(), Promote));
        Assert.Equal("Dispatched", (await f.Snapshot()).Operation!.Phase);
        Assert.Equal(1, wire.Disposed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task FailoverStopsAndWaitsForProof(bool cluster)
    {
        Assert.Equal(AwaitingObservation, await Run(await f.Snapshot(cluster), cluster ? Promote : Elect, new AclLoadStep(P.Name, null)));
        Assert.Equal(cluster ? "failover" : "coordinated mymaster", Assert.Single(wire.Sent));
        var live = await f.Snapshot(cluster);
        Assert.Equal("Verifying", live.Operation!.Phase);
        Assert.Equal(AwaitingObservation, await Executor.VerifyAsync(live, new(), ct));
        ExecutionSnapshot won = cluster ?
            new(await f.Client.GetAsync<ValkeyCluster>(Fixture.Key), Cluster(promotedShard: 0) with { MaxClusterEpoch = Known(11L) }) :
            new(await f.Client.GetAsync<ValkeySentinel>(Fixture.Key), Sentinel(2));
        Assert.Equal(Succeeded, await Executor.VerifyAsync(won, new(), ct));
    }

    [Theory]
    [InlineData("running", false)]
    [InlineData("transferring", false)]
    [InlineData("failed", true)]
    [InlineData("aborted", true)]
    [InlineData("cancelled", true)]
    public async Task MigrationChecksExclusiveSourceAndNeverResends(string phase, bool retry)
    {
        wire.Migrations = [new("op", "out", Move.SlotRanges, P.Name, T.Name, phase, null, new Dictionary<string, string>())];
        if (retry)
        {
            wire.Nodes = [new(P.Name, "ip", [], null, 10, "connected", [new(0, 9)], []), new(T.Name, "ip", [], null, 10, "connected", [new(9, 10)], [])];
            Assert.Equal(PreconditionFailed, await Run(await f.Snapshot(), Move));
            Assert.Empty(wire.Sent);
            wire.Nodes = null;
        }
        Assert.Equal(AwaitingObservation, await Run(await f.Snapshot(), Move, Promote));
        Assert.Equal(retry ? new[] { "cancel", "migrate " + T.Name } : [], wire.Sent);
        var op = (await f.Snapshot()).Operation!;
        Assert.Equal("Verifying", op.Phase);
        Assert.Equal("0-9", Assert.Single(op.SlotRanges!));
    }

    [Fact]
    public async Task SerialClusterCommandsAndIdempotentForget()
    {
        wire.OnSend = command => command.StartsWith("forget", StringComparison.Ordinal) ?
            throw new Resp3ServerException(new Resp3Value.SimpleError("ERR Unknown node abc")) : Task.CompletedTask;
        Assert.Equal(Succeeded, await Run(await f.Snapshot(),
            new ClusterMeetStep(P.Name, P.Name, T.PodIp!, 6379, T.Name),
            new ClusterReplicateStep(R.Name, R.Name, P.Name, P.Name),
            new DynamicConfigSetStep(P.Name, P.Name, [new("timeout", "4")], false),
            new AclLoadStep(P.Name, P.Name), new ClusterForgetStep("abc", [P.Name, R.Name])));
        Assert.Equal(["meet 10.0.1.1:6379", "replicate " + P.Name, "set timeout 4", "acl", "forget abc", "forget abc"], wire.Sent);
        Assert.Equal(6, wire.Disposed);
    }

    [Fact]
    public async Task SerialSentinelCommands()
    {
        var replica = Node(null, 1);
        Assert.Equal(Succeeded, await Run(await f.Snapshot(false),
            new ReplicaOfStep(replica.Name, replica.Runtime().RunId, new("10.0.0.1", 6379)),
            new DynamicConfigSetStep(replica.Name, replica.Runtime().RunId, [new("timeout", "4")], true),
            new SentinelSetStep(V.Name, V.Name, "db", [new("quorum", "2")]), new SentinelResetStep(V.Name, V.Name, "db")));
        Assert.Equal(["replicaof 10.0.0.1", "set timeout 4", "rewrite", "sentinel set db", "flush", "reset db"], wire.Sent);
    }

    [Fact]
    public async Task InfrastructureFilesCreationAndLabels()
    {
        var live = await f.Snapshot();
        var member = new WorkloadMember(MemberRole.Primary, 0, 1, 0);
        await new WorkloadProjector(f.Client, live.Target).ApplyInfrastructureAsync([0, 1, 2, 3], ct);
        Assert.Equal(Succeeded, await Run(live, new ProjectInfrastructureStep([0, 1, 2]), new ProjectFilesStep(null),
            new EnsureMemberStep(member), new SyncRoleLabelStep(member with { Role = MemberRole.Replica })));
        Assert.Equal(3, (await f.Client.ListAsync<V1PodDisruptionBudget>()).Count);
        Assert.Equal("replica", (await f.Client.GetAsync<V1Pod>(new("ns", P.Name))).Metadata.Labels[WorkloadLabels.Role]);
        Assert.Contains("users.acl", (await f.Client.GetAsync<V1Secret>(new("ns", live.Target.Names.Acl))).Data.Keys);
    }

    private async Task<(ExecutionSnapshot Snapshot, ObservedMember Member)> Provision(bool delete)
    {
        var claim = new V1PersistentVolumeClaim { Metadata = new() { NamespaceProperty = "ns", Name = P.PvcName } };
        var pod = new V1Pod { Metadata = new() { NamespaceProperty = "ns", Name = P.Name } };
        await f.Client.CreateAsync(claim);
        await f.Client.CreateAsync(pod);
        var cluster = await f.Client.GetAsync<ValkeyCluster>(Fixture.Key);
        var policy = cluster.Spec!.Storage.RetentionPolicy;
        if (delete) policy.WhenScaled = policy.WhenReplaced = "Delete";
        var member = P with { PodUid = pod.Metadata.Uid, PvcUid = claim.Metadata.Uid };
        return (new(cluster, Cluster(edit: m => m.Name == P.Name ? member : m)), member);
    }

    [Theory]
    [InlineData(null, true)]
    [InlineData(PvcLifecycleTransition.WhenScaled, true)]
    [InlineData(PvcLifecycleTransition.WhenScaled, false)]
    [InlineData(PvcLifecycleTransition.WhenReplaced, true)]
    [InlineData(PvcLifecycleTransition.WhenReplaced, false)]
    public async Task EvictionPreservesUnlessExplicit(PvcLifecycleTransition? reason, bool delete)
    {
        var (snapshot, m) = await Provision(delete);
        Assert.Equal(AwaitingObservation, await Run(snapshot, new EvictMemberPodStep(m.Name, m.PodUid!, m.PvcName, m.PvcUid, reason), Promote));
        Assert.Empty(await f.Client.ListAsync<V1Pod>());
        Assert.Equal(delete && reason != null, !(await f.Client.ListAsync<V1PersistentVolumeClaim>()).Any());
        Assert.Empty(wire.Sent);
    }

    [Fact]
    public async Task DeleteReplacementRequiresExpectedClaim()
    {
        var (snapshot, m) = await Provision(true);
        Assert.Equal(Succeeded, await Run(snapshot, new DeleteReplacedPvcStep(m.PvcName, m.PvcUid!)));
        Assert.Empty(await f.Client.ListAsync<V1PersistentVolumeClaim>());
    }

    [Fact]
    public async Task NextStepCheckpointConflictIsRetryableAndStopsDispatch()
    {
        wire.OnSend = _ => f.PatchClusterStatusAsync();
        var first = new AclLoadStep(P.Name, P.Name);
        Assert.Equal(PreconditionFailed, await Run(await f.Snapshot(), first, Promote));
        Assert.Equal("acl", Assert.Single(wire.Sent));
        var live = await f.Snapshot();
        Assert.Equal(first.StepId, live.Operation!.CurrentStepId);
        Assert.Equal(Succeeded, await Executor.VerifyAsync(live, new(), ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task InterruptedProjectionCanBeReplannedAfterRestart(bool files)
    {
        var live = await f.Snapshot();
        var names = live.Target.Names;
        TransitionStep step = files ? new ProjectFilesStep(null) : new ProjectInfrastructureStep([0, 1, 2]);
        var secret = new V1Secret { Metadata = new() { Name = names.Acl, NamespaceProperty = "ns" } };
        var service = new V1Service { Metadata = new() { Name = names.Client, NamespaceProperty = "ns" } };
        // A foreign resource interrupts the projection after its first successful apply.
        if (files) await f.Client.CreateAsync(secret);
        else await f.Client.CreateAsync(service);
        await Assert.ThrowsAsync<InvalidOperationException>(() => Run(live, step));
        var interrupted = await f.Snapshot();
        Assert.Equal("Preparing", interrupted.Operation!.Phase);
        Assert.Equal(step.StepId, interrupted.Operation.CurrentStepId);
        if (files) await f.Client.DeleteAsync(secret);
        else await f.Client.DeleteAsync(service);
        var restarted = new TransitionExecutor(new(f.Client), wire);
        Assert.Equal(Succeeded, await restarted.ExecuteAsync(interrupted,
            new("Bootstrap", [step], [], 3, 2, false), f.Credentials, [], ct));
        Assert.Equal("Succeeded", (await f.Snapshot()).Operation!.Phase);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MissingTlsSecretOrKeyIsPreflightFailure(bool exists)
    {
        var live = await f.Snapshot();
        if (exists) await f.Client.CreateAsync(new V1Secret
        {
            Metadata = new() { Name = live.Target.TlsSecret, NamespaceProperty = "ns" },
            Data = new Dictionary<string, byte[]> { ["ca.crt"] = [1], ["tls.crt"] = [2] }
        });
        var executor = new TransitionExecutor(f.State, new LiveValkeyExecutionTransport(f.Client));
        Assert.Equal(PreconditionFailed, await executor.ExecuteAsync(live,
            new("RollingUpgrade", [Promote], [], 3, 2, false), f.Credentials, [], ct));
        Assert.Equal("Failed", (await f.Snapshot()).Operation!.Phase);
    }

    [Fact]
    public Task PdbRejectionSurvivesConcurrentStatusPatch() => EvictionBudgetTests.CheckBudgetAsync(true);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RejectionSurvivesConcurrentStatusPatchWithoutReplay(bool server)
    {
        wire.OnConnect = f.PatchClusterStatusAsync;
        wire.Loading = !server;
        wire.OnSend = _ => throw new Resp3ServerException(new Resp3Value.SimpleError("ERR rejected"));
        Assert.Equal(server ? ExecutionStatus.Failed : PreconditionFailed, await Run(await f.Snapshot(), Promote));
        Assert.Equal(server ? 1 : 0, wire.Sent.Count);
        var root = await f.Client.GetAsync<ValkeyCluster>(Fixture.Key);
        Assert.Equal("Updating", root.Status!.Phase);
        Assert.Equal("Failed", root.Status.Operation!.Phase);
    }

    [Fact]
    public async Task CancelledPreflightCanStillRecordRejection()
    {
        using var cancelled = new CancellationTokenSource();
        wire.OnConnect = async () =>
        {
            await f.PatchClusterStatusAsync();
            cancelled.Cancel();
            cancelled.Token.ThrowIfCancellationRequested();
        };
        Assert.Equal(PreconditionFailed, await Executor.ExecuteAsync(await f.Snapshot(),
            new("RollingUpgrade", [Promote], [], 3, 2, false), f.Credentials, [], cancelled.Token));
        Assert.Empty(wire.Sent);
        Assert.Equal("Failed", (await f.Snapshot()).Operation!.Phase);
    }

    [Fact]
    public async Task RejectionCannotOverwriteDifferentOperation()
    {
        wire.Loading = true;
        wire.OnConnect = async () =>
        {
            var other = new OperationStateMachine.Cursor(f.State, await f.Snapshot());
            await other.SaveAsync(other.Start("BackupBarrier", "different"), ct);
        };
        Assert.Equal(PreconditionFailed, await Run(await f.Snapshot(), Promote));
        Assert.Equal("different", (await f.Snapshot()).Operation!.RequestUid);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task LaterRejectionKeepsPartialMutationFenced(bool forget)
    {
        wire.OnSend = _ => wire.Sent.Count == 1 ? Task.CompletedTask :
            throw new Resp3ServerException(new Resp3Value.SimpleError("ERR rejected"));
        TransitionStep step = forget ? new ClusterForgetStep("old", [P.Name, R.Name]) :
            new DynamicConfigSetStep(P.Name, P.Name, [new("timeout", "4"), new("maxclients", "1000")], false);
        Assert.Equal(AmbiguousOutcomeAwaitingObservation, await Run(await f.Snapshot(), step));
        Assert.Equal(2, wire.Sent.Count);
        Assert.Equal("Dispatched", (await f.Snapshot()).Operation!.Phase);
    }

    [Theory]
    [InlineData("loading")]
    [InlineData("self")]
    [InlineData("promoted")]
    [InlineData("existing")]
    [InlineData("unattached")]
    public async Task ReplicaOfRechecksRoleBeforeAttachment(string scenario)
    {
        var r = Node(null, 1);
        var primary = Node(null, 0);
        wire.Loading = scenario == "loading";
        if (scenario is "promoted" or "existing" or "unattached") wire.Role = new RoleInfo.Primary(0, []);
        var topology = Sentinel(edit: m => m.Name == r.Name && scenario is "unattached" or "existing"
            ? m.With(m.Runtime() with
            {
                Role = ObservedNodeRole.Primary,
                PrimaryEndpoint = null,
                ReplicationOffset = Known(scenario == "unattached" ? 0L : 100L)
            }) : m);
        var snapshot = new ExecutionSnapshot(await f.Client.GetAsync<ValkeySentinel>(Fixture.Key), topology);
        var step = new ReplicaOfStep(r.Name, r.Runtime().RunId, new(scenario == "self" ? r.PodAddress! : primary.PodAddress!, 6379));
        Assert.Equal(scenario == "unattached" ? Succeeded : PreconditionFailed, await Run(snapshot, step));
        Assert.Equal(scenario == "unattached" ? 1 : 0, wire.Sent.Count);
        Assert.Equal(scenario == "unattached" ? 2 : 1, wire.Disposed);
    }

    [Fact]
    public async Task RoleOnlyPlanPreservesBackupBarrier()
    {
        var before = await f.Snapshot();
        var member = new WorkloadMember(MemberRole.Primary, 0, 1, 0);
        await new WorkloadProjector(f.Client, before.Target).ApplyMemberAsync(member, f.Credentials, ct);
        var coord = new PeripheralOperationCoordinator(Executor);
        Assert.Equal(Succeeded, (await coord.AcquireBackupBarrierAsync(before, "backup", false, ct)).Status);
        var pod = await f.Client.GetAsync<V1Pod>(new("ns", P.Name));
        var observed = Cluster(promotedShard: 0, edit: m => m.Name == P.Name
            ? m with { PodUid = pod.Metadata.Uid, CurrentRoleLabel = "primary", Serving = false } : m);
        var live = new ExecutionSnapshot(await f.Client.GetAsync<ValkeyCluster>(Fixture.Key), observed);
        var plan = Execute(live.Plan(Now, new() { ActiveBackupBarrierUid = "backup" }), "ConfigSync");
        var label = plan.Single<SyncRoleLabelStep>();
        Assert.Equal(ExecutionStatus.Blocked, await Run(live, label, Promote));
        Assert.Equal(Succeeded, await Executor.ExecuteAsync(live, plan, f.Credentials, [], ct));
        Assert.Equal(live.Version, (await f.Snapshot()).Version);
        Assert.Equal("replica", (await f.Client.GetAsync<V1Pod>(new("ns", P.Name))).Metadata.Labels[WorkloadLabels.Role]);
        Assert.Equal(ExecutionStatus.Failed, await coord.VerifyAndReleaseBackupBarrierAsync(live, "backup", ct));
    }
}
