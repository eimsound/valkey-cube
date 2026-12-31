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
        var observed = Artifacts with { ServiceSelectors = new(true, MemberRole.Replica) };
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
        Blocked(Plan(recovered, new() { Quorum = 3 }), PlanBlockKind.AwaitingSentinelQuorum);
    }
}
