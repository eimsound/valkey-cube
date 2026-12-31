using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Planning;

public sealed class ReaderRoutingTests
{
    [Theory]
    [InlineData(true, ValkeyReaderScaleModes.Fixed)]
    [InlineData(true, ValkeyReaderScaleModes.HpaDelegated)]
    [InlineData(false, ValkeyReaderScaleModes.Fixed)]
    [InlineData(false, ValkeyReaderScaleModes.HpaDelegated)]
    public void OnlyAnAlreadySelectableVerifiedReaderCanChangeTheRoute(bool cluster, string mode)
    {
        var c = Cluster(readers: 2);
        var s = Sentinel() with { Readers = [Node(null, 3, MemberTier.Reader), Node(null, 4, MemberTier.Reader)] };
        var observed = Artifacts with { ServiceSelectors = PublishedCore(cluster ? c.Shards[0].Members[1] : s.Core[1]) };
        var first = cluster ? c.Readers[0] : s.Readers[0];
        var second = (cluster ? c.Readers[1] : s.Readers[1]) with { PodReady = false };
        EndpointProjection Project(ObservedMember m) => cluster
            ? EndpointProjection.Plan(c with { Readers = [m, second], Artifacts = observed }, null, 2)
            : EndpointProjection.Plan(null, s with { Readers = [m, second], Artifacts = observed }, 2);
        var live = first.Runtime();
        foreach (var candidate in new[]
        {
            first with { Serving = false }, first with { CurrentRoleLabel = WorkloadLabels.PendingRole },
            first with { PodReady = false }, first with { PodTerminating = true }, first with { PvcBound = false },
            first with { Runtime = Unknown<ObservedNodeRuntime>() },
            first.With(live with { SyncInProgress = true }), first.With(live with { PrimaryLinkStatus = "down" }),
            first.With(live with { PrimaryEndpoint = new(Address(first.ShardId, 1), ValkeyConfigRenderer.DataPort) }),
            first.With(live with { Role = ObservedNodeRole.Primary, PrimaryEndpoint = null })
        })
        {
            var route = Project(candidate).Read;
            Assert.True(route.Available);
            Assert.Equal(MemberRole.Replica, route.Role);
            Assert.Equal(ReadRouteReason.AwaitingReader, route.Reason);
        }
        if (cluster) Assert.Equal(MemberRole.Replica, Project(first.With(live with { ClusterState = "fail" })).Read.Role);

        var up = cluster
            ? Plan(c with { Readers = [first, second], Artifacts = observed }, new() { ReadReplicas = 2, ReaderScaleMode = mode })
            : Plan(s with { Readers = [first, second], Artifacts = observed }, new() { ReadReplicas = 2, ReaderScaleMode = mode });
        var change = Assert.IsType<ProjectInfrastructureStep>(Assert.Single(Assert.IsType<PlanDecision.Execute>(up).Plan.Steps));
        Assert.Equal(MemberRole.Reader, change.ReadRole);
        Assert.Equal(ReadRouteReason.SwitchingToReaders, Project(first).Read.Reason);
    }

    [Fact]
    public void RetiredReplicaReportsCannotResetASecondVoterBeforeQuorumReturns()
    {
        ObservedSentinelTopology AfterRemoval(bool rediscovered) => Sentinel(edit: m => m.Tier != MemberTier.Sentinel ? m :
            m.With(m.Runtime() with
            {
                Vote = m.Runtime().Vote! with
                {
                    QuorumAvailable = m.MemberId != 0 || rediscovered,
                    Replicas = m.MemberId == 0 ? [] : [new("10.1.0.4", ValkeyConfigRenderer.DataPort)]
                }
            }));
        var recovering = AfterRemoval(false) with { Health = TopologyHealthVerdict.Degraded };
        Blocked(Plan(recovering), PlanBlockKind.AwaitingSentinelQuorum);
        Assert.Empty(EndpointProjection.Plan(null, recovering, 0).Changes);
        var recovered = AfterRemoval(true);
        var step = Assert.IsType<SentinelResetStep>(Assert.Single(Execute(Plan(recovered), "ConfigSync").Steps));
        Assert.Equal(recovered.Voters[1].Name, step.VoterMember);
        var first = recovered.Voters[0];
        var partial = first.With(first.Runtime() with
        {
            // CKQUORUM succeeds only because the next RESET target is visible.
            Vote = first.Runtime().Vote! with
            {
                OtherSentinels = [new(recovered.Voters[1].PodAddress!, ValkeyConfigRenderer.SentinelPort)]
            }
        });
        Blocked(Plan(recovered with { Voters = [partial, .. recovered.Voters.Skip(1)] }),
            PlanBlockKind.AwaitingSentinelQuorum);
    }

    [Fact]
    public void FullQuorumDefersCleanupWithoutStarvingMaintenance()
    {
        var spec = new ValkeySentinelSpec { Quorum = 3 };
        ObservedSentinelTopology WithGhost(int primary = 0) => Sentinel(primary, m =>
            m is { Tier: MemberTier.Sentinel, MemberId: 0 } ? m.With(m.Runtime() with
            {
                Vote = m.Runtime().Vote! with { Replicas = [new("10.1.0.4", ValkeyConfigRenderer.DataPort)] }
            }) : m);
        var view = WithGhost();
        Assert.IsType<PlanDecision.NoOp>(Plan(view, spec));
        var replica = view.Core[1];
        ObservedSentinelTopology Change(ObservedMember m) => view with { Core = [view.Core[0], m, view.Core[2]] };
        var upgrade = Execute(Plan(Change(replica with { ImageDrifted = true }), spec), "RollingUpgrade");
        Assert.Equal(replica.Name, upgrade.Single<EvictMemberPodStep>().MemberName);
        var pending = Change(replica.With(replica.Runtime() with { TlsRotationStatus = TlsRotationStatus.PendingReload }));
        Blocked(Plan(pending, spec), PlanBlockKind.Stabilizing);
        var reload = Execute(Plan(pending, spec, new() { TlsPendingSince = Now.AddMinutes(-5) }), "RollingUpgrade");
        Assert.Equal(replica.Name, reload.Single<EvictMemberPodStep>().MemberName);
        var promoted = WithGhost(1);
        var stable = new PlanningPolicyContext { HealthHistory = [new(promoted.Core[0].Name, Now.AddMinutes(-5), true)] };
        Execute(Plan(promoted, spec, stable), "Failback").Single<ControlledSentinelFailoverStep>();
        // Restarting a voter would still lose quorum.
        var voter = view.Voters[0] with { ImageDrifted = true };
        Blocked(Plan(view with { Voters = [voter, .. view.Voters.Skip(1)] }, spec), PlanBlockKind.AwaitingPodReadiness);
    }

    [Fact]
    public void ResetVerificationRecognizesStillPresentSurplusButNotTerminatingReaders()
    {
        var reader = Node(null, 3, MemberTier.Reader);
        var view = Sentinel(edit: m => m is { Tier: MemberTier.Sentinel, MemberId: 1 } ? m.With(m.Runtime() with
        {
            Vote = m.Runtime().Vote! with { Replicas = [new(reader.PodAddress!, ValkeyConfigRenderer.DataPort)] }
        }) : m);
        var step = Execute(Plan(view), "ConfigSync").Single<SentinelResetStep>();
        var status = new ValkeySentinelStatus
        {
            Operation = new() { Phase = "Verifying", Kind = "ConfigSync", CurrentStepId = step.StepId }
        };
        var policy = new PlanningPolicyContext { DispatchedStep = step };
        var paused = new ValkeySentinelSpec { Maintenance = new() { Paused = true } };
        PlanDecision Verify(ObservedMember surplus) => Plan(view with { Orphans = [surplus] }, paused, policy, status);
        Assert.IsType<PlanDecision.Paused>(Verify(reader));
        Blocked(Verify(reader with { PodTerminating = true }), PlanBlockKind.DispatchedOperationInFlight);
        Assert.IsType<PlanDecision.NoOp>(Plan(view with { Readers = [reader] }, new() { ReadReplicas = 1 }));
    }
}
