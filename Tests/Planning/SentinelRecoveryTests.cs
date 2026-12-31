using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Planning.PlanBlockKind;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Planning;

public sealed class SentinelRecoveryTests
{
    private static ReplicationInfo History(char current, long offset, char? prior = null, long? next = null) =>
        new("master", new string(current, 40), offset, null, null, 0, null, null, null, null, [])
        {
            SecondaryReplicationId = prior.HasValue ? new string(prior.Value, 40) : null,
            SecondReplicationOffset = next
        };

    private static ObservedSentinelTopology Returned(ReplicationInfo history, bool empty = true) =>
        Sentinel(1, m => m.Tier != MemberTier.Core ? m : m.MemberId switch
        {
            0 => m.With(m.Runtime() with
            {
                Role = ObservedNodeRole.Primary,
                PrimaryEndpoint = null,
                KeyspaceEmpty = empty,
                Replication = history,
                ReplicationOffset = Known(history.PrimaryOffset)
            }),
            1 => m.With(m.Runtime() with { Replication = History('b', 100, 'a', 91) }),
            _ => m
        });

    [Theory]
    [InlineData('a', 90, null, null, true)]
    [InlineData('a', 91, null, null, false)]
    [InlineData('b', 100, null, null, true)]
    [InlineData('b', 101, null, null, false)]
    [InlineData('c', 90, 'a', 91L, true)]
    [InlineData('c', 90, 'a', 90L, false)]
    [InlineData('c', 90, 'd', 91L, false)]
    [InlineData('c', 100, null, null, false)]
    public void EmptyKeyspaceCannotOverrideReplicationHistory(char id, long offset, char? previous, long? next, bool safe)
    {
        var view = Returned(History(id, offset, previous, next));
        var decision = Plan(view);
        if (safe)
        {
            var step = Assert.IsType<ReplicaOfStep>(Assert.Single(Execute(decision, "ConfigSync").Steps));
            Assert.Equal(view.Core[0].Name, step.ReplicaMember);
            Assert.Equal(view.Core[1].PodAddress, step.PrimaryEndpoint!.Host);
            Assert.True(step.RewriteConfig);
        }
        else
        {
            var message = Blocked(decision, RecoveryRequired).Reason;
            Assert.Contains(view.Core[1].Name, message);
            Assert.Contains($"replace-member-volume={view.Core[0].Name}:1:{view.Core[0].PvcUid}", message);
        }
    }

    [Fact]
    public void ReplacementIsLimitedToTheExactConflictAndHonorsMaintenanceAndBarriers()
    {
        var view = Returned(History('c', 90)) with { Health = TopologyHealthVerdict.RecoveryRequired };
        var peer = view.Core[0];
        static VolumeReplacement Replace(ObservedMember m) => new(m.Name, m.Incarnation, m.PvcUid!);
        var request = Replace(peer);
        var policy = new PlanningPolicyContext { Recovery = request };
        foreach (var wrong in new[] { Replace(view.Core[1]), Replace(view.Core[2]), Replace(view.Voters[0]),
            request with { ExpectedIncarnation = 2 }, request with { ExpectedPvcUid = "different" } })
            Blocked(Plan(view, policy: policy with { Recovery = wrong }), RecoveryRequired);
        Assert.IsType<PlanDecision.Paused>(Plan(view, new() { Maintenance = new() { Paused = true } }, policy));
        Blocked(Plan(view, policy: policy with { ActiveBackupBarrierUid = "backup" }), ActiveBarrier);
        Blocked(Plan(view, policy: policy with { ActiveRestoreBarrierUid = "restore" }), ActiveBarrier);
        Blocked(Plan(view with { ConsensusPrimaryMember = Unknown<string>() }, policy: policy), RecoveryRequired);
        Blocked(Plan(view with { Health = TopologyHealthVerdict.Unknown }, policy: policy), AmbiguousTopology);
        foreach (var invalid in new[]
        {
            peer with { RecordedPvcUid = "other" }, peer with { PodTerminating = true },
            peer.With(peer.Runtime() with { HasDownstreamReplicas = true }),
            peer.With(peer.Runtime() with { Replication = peer.Runtime().Replication! with { ConnectedReplicas = 1 } })
        })
            Blocked(Plan(view with { Core = [invalid, .. view.Core.Skip(1)] }, policy: policy), RecoveryRequired);

        var plan = Execute(Plan(view, policy: policy), "Recovery");
        var evict = plan.Single<EvictMemberPodStep>();
        Assert.Equal(peer.PodUid, evict.ExpectedPodUid);
        Assert.Equal(peer.PvcUid, evict.ExpectedPvcUid);
        Assert.Equal(PvcLifecycleTransition.WhenReplaced, evict.PvcTransition);
        Assert.Equal(new WorkloadMember(MemberRole.Replica, peer.MemberId, 2), plan.Single<EnsureMemberStep>().Member);
        Assert.Equal(2, plan.Steps.Count);
    }

    [Fact]
    public void RestartAcknowledgesOnlyAConfirmedElectionBeforeSurfacingRecovery()
    {
        var view = Returned(History('c', 100)) with { Health = TopologyHealthVerdict.RecoveryRequired };
        var op = new ValkeyOperationRecord { Phase = "Verifying", Kind = "RollingUpgrade", SourceMember = view.Core[0].Name };
        var status = new ValkeySentinelStatus { Operation = op };
        Blocked(Plan(view, status: status), RecoveryRequired);
        Blocked(Plan(view with { ConsensusPrimaryMember = Unknown<string>() }, status: status), DispatchedOperationInFlight);
        op.SourceMember = view.Core[1].Name;
        Blocked(Plan(view, status: status), DispatchedOperationInFlight);
    }

    [Fact]
    public void ConflictingReadingsOrExistingReplacementClaimCannotBeUsedForRecovery()
    {
        var view = Returned(History('c', 90));
        var peer = view.Core[0];
        var policy = new PlanningPolicyContext { Recovery = new(peer.Name, peer.Incarnation, peer.PvcUid!) };
        var inconsistent = peer.With(peer.Runtime() with { ReplicationOffset = Known(91L) });
        Blocked(Plan(view with { Core = [inconsistent, .. view.Core.Skip(1)] }, policy: policy), AmbiguousTopology);
        var retained = peer with { PvcName = WorkloadNaming.Pvc(peer.Name, 2), Incarnation = 2 };
        Blocked(Plan(view with { RetainedPvcs = [retained] }, policy: policy), RecoveryRequired);
    }

    [Fact]
    public void PopulatedZeroOffsetAndMissingQuorumNeverAuthorizeAttachment()
    {
        var view = Returned(History('c', 0), empty: false);
        Blocked(Plan(view), RecoveryRequired);
        Blocked(Plan(view with { ConsensusPrimaryMember = Unknown<string>() }), AmbiguousTopology);
    }
}
