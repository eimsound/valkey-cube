using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;
using static ValkeyCube.Planning.PlanBlockKind;

namespace ValkeyCube.Tests.Planning;

public class PolicyTests
{
    private static PlanningPolicyContext Stable(string name) => new() { HealthHistory = [new(name, Now.AddMinutes(-5), true)] };

    [Fact]
    public void FailbackRequiresUninterruptedHealthCooldownAndFlapBudget()
    {
        var snapshot = Cluster(promotedShard: 0);
        var target = snapshot.Shards[0].Members[0];
        var policy = Stable(target.Name);
        Blocked(Plan(snapshot), Stabilizing);
        Blocked(Plan(snapshot, policy: policy with
        {
            HealthHistory = [.. policy.HealthHistory, new(target.Name, Now.AddMinutes(-1), false), new(target.Name, Now, true)]
        }), Stabilizing);
        Blocked(Plan(snapshot, policy: policy with { LastFailoverAt = Now.AddMinutes(-1) }), CooldownActive);
        Blocked(Plan(snapshot, policy: policy with { FlapHistory = [Now.AddMinutes(-1), Now] }), FlapCircuitOpen);
        var allowed = policy with { FlapHistory = [Now.AddHours(-1), Now.AddMinutes(-15)], LastFailoverAt = Now.AddMinutes(-15) };
        var step = Execute(Plan(snapshot, policy: allowed), "Failback").Single<ControlledClusterFailoverStep>();
        Assert.Equal(target.Name, step.TargetReplicaMember);
        Assert.Equal(10, step.ExpectedEpoch);
        var spec = new ValkeyClusterSpec();
        spec.Placement.Failback.Enabled = false;
        Assert.IsType<PlanDecision.NoOp>(Plan(snapshot, spec, allowed));
    }

    [Theory]
    [InlineData("lag")]
    [InlineData("ack")]
    [InlineData("unknown")]
    [InlineData("unreachable")]
    [InlineData("sync")]
    [InlineData("link")]
    public void UnsafeReplicaBlocksSwitch(string condition)
    {
        var snapshot = Cluster(promotedShard: 0, edit: m => m is { ShardId: 0, MemberId: 0 } ?
            m.With(m.Runtime() with
            {
                LastPrimaryAckSeconds = condition switch
                {
                    "unreachable" => new Observation<long>.Unreachable("timeout"),
                    "ack" => Known(3L),
                    _ => Known(1L)
                },
                ReplicationLagBytes = condition == "unknown" ? Unknown<long>() : Known(condition == "lag" ? 1048577L : 0L),
                PrimaryLinkStatus = condition == "link" ? "down" : "up",
                SyncInProgress = condition == "sync"
            }) : m);
        Blocked(Plan(snapshot, policy: Stable(snapshot.Shards[0].Members[0].Name)), AwaitingPodReadiness);
    }

    [Fact]
    public void RebalanceEvenWhenCanonicalPrimariesAreAllActive()
    {
        var snapshot = Cluster(edit: m => m.ShardId == 0 ? m with { Zone = Known(m.MemberId == 0 ? "z1" : "z0") } : m);
        var step = Execute(Plan(snapshot, policy: Stable(snapshot.Shards[0].Members[1].Name)), "Failback")
            .Single<ControlledClusterFailoverStep>();
        Assert.Equal("db-vkc-s0-1", step.TargetReplicaMember);
    }

    [Fact]
    public void SentinelFailbackUsesQuorumAndAcceptsDifferentWinner()
    {
        var snapshot = Sentinel(1);
        var step = Execute(Plan(snapshot, policy: Stable(snapshot.Core[0].Name)), "Failback").Single<ControlledSentinelFailoverStep>();
        Assert.Equal(snapshot.Core[1].Name, step.CurrentPrimaryMember);
        var op = new ValkeyOperationRecord { Kind = "Failback", Phase = "Verifying", CurrentStepId = step.StepId };
        var spec = new ValkeySentinelSpec { Maintenance = new() { Paused = true } };
        var policy = new PlanningPolicyContext { DispatchedStep = step };
        Blocked(Plan(snapshot, spec, policy, new() { Operation = op }), DispatchedOperationInFlight);
        Assert.IsType<PlanDecision.Paused>(Plan(Sentinel(2), spec, policy, new() { Operation = op }));
    }

    [Theory]
    [InlineData("Dispatched")]
    [InlineData("Verifying")]
    public void NoReplayEvenWhilePausedOrAfterDeadline(string phase)
    {
        var snapshot = Cluster();
        var spec = new ValkeyClusterSpec { Maintenance = new() { Paused = true } };
        var op = new ValkeyOperationRecord
        {
            Kind = "ShardScaleOut",
            Phase = phase,
            TargetMember = "db-vkc-s0-0",
            TargetNativeId = "db-vkc-s0-0",
            SlotRanges = ["5462-5464"],
            DeadlineAt = Now.AddSeconds(2).UtcDateTime
        };
        var status = new ValkeyClusterStatus { Operation = op };
        Assert.Equal(TimeSpan.FromSeconds(2), Blocked(Plan(snapshot, spec, status: status), DispatchedOperationInFlight).RequeueAfter);
        op.DeadlineAt = Now.UtcDateTime;
        Blocked(Plan(snapshot, status: status), VerificationTimedOut);
        op.SlotRanges = ["0-5461"];
        Assert.IsType<PlanDecision.Paused>(Plan(snapshot, spec, status: status));
    }

    [Fact]
    public void RecoveryRequiresMatchingVolumeAndBumpsOnlyReplacedMember()
    {
        var cluster = Cluster() with { Health = TopologyHealthVerdict.RecoveryRequired };
        var old = cluster.Shards[0].Members[1];
        Blocked(Plan(cluster), RecoveryRequired);
        Blocked(Plan(cluster, policy: new() { Recovery = new(old.Name, 1, "wrong") }), RecoveryRequired);
        var recovery = Execute(Plan(cluster, policy: new() { Recovery = new(old.Name, 1, old.PvcUid!) }), "Recovery");
        Assert.Equal(PvcLifecycleTransition.WhenReplaced, recovery.Single<EvictMemberPodStep>().PvcTransition);
        Assert.Equal(2, recovery.Single<EnsureMemberStep>().Member.Incarnation);
        Assert.Null(recovery.Single<EnsureMemberStep>().Member.ExpectedNativeId);
        Assert.Single(recovery.DesiredMembers, m => m.Incarnation == 2);
        Blocked(Plan(cluster with { Health = TopologyHealthVerdict.Unknown }), AmbiguousTopology);
        Blocked(Plan(Sentinel() with { Health = TopologyHealthVerdict.Unknown }), AmbiguousTopology);
    }

    [Fact]
    public void BarrierPreventsChangesButAllowsRoleProjection()
    {
        var policy = new PlanningPolicyContext { ActiveBackupBarrierUid = "backup" };
        Blocked(Plan(Cluster(), new() { ReadReplicas = 1 }, policy), ActiveBarrier);
        Blocked(Plan(Cluster(promotedShard: 0), policy: policy), ActiveBarrier);
        Blocked(Plan(Sentinel(edit: m => m with { ImageDrifted = true }), policy: policy), ActiveBarrier);
        var sync = Execute(Plan(Cluster(edit: m => m with { CurrentRoleLabel = null }), policy: policy), "ConfigSync");
        Assert.All(sync.Steps, s => Assert.IsType<SyncRoleLabelStep>(s));
    }

    [Fact]
    public void StaleGossipIsForgottenOnlyBySurvivors()
    {
        var snapshot = Cluster() with { StaleClusterNodeIds = new HashSet<string> { "gone" } };
        var forget = Execute(Plan(snapshot), "ConfigSync").Single<ClusterForgetStep>();
        Assert.Equal("gone", forget.ForgottenNativeId);
        Assert.Equal(6, forget.Expectations.Count);
    }

    [Fact]
    public void EvictionCheckpointRequiresPodIdentityChangeAndPreservesIncarnationOnRecreate()
    {
        var snapshot = Cluster(edit: m => m with { ImageDrifted = m.MemberId == 1 });
        var evict = Execute(Plan(snapshot), "RollingUpgrade").Single<EvictMemberPodStep>();
        var status = new ValkeyClusterStatus { Operation = new() { Phase = "Dispatched", Kind = "RollingUpgrade", CurrentStepId = evict.StepId } };
        var policy = new PlanningPolicyContext { DispatchedStep = evict };
        Blocked(Plan(snapshot, policy: policy, status: status), DispatchedOperationInFlight);
        var missing = Cluster(edit: m => m.Name == evict.MemberName ? m with
        {
            PodPresence = ObjectPresence.Missing,
            PodUid = null,
            Runtime = Unknown<ObservedNodeRuntime>(),
            PodReady = false
        } : m);
        var ensure = Execute(Plan(missing, policy: policy, status: status), "RollingUpgrade").Single<EnsureMemberStep>();
        Assert.Equal(1, ensure.Member.Incarnation);
        Assert.Equal(evict.MemberName, ensure.Member.ExpectedNativeId);
    }

    [Fact]
    public void RestoreBarrierCannotBeBypassedByUnrelatedRestore()
    {
        var snapshot = Cluster();
        Blocked(Plan(snapshot, policy: new() { ActiveRestoreBarrierUid = "held" }), ActiveBarrier);
    }
}
