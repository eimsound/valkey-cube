using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Planning;

public class SentinelReaderScaleToZeroTests
{
    [Theory]
    [InlineData(ValkeyReaderScaleModes.Fixed)]
    [InlineData(ValkeyReaderScaleModes.HpaDelegated)]
    public void SelectorRepairAndEvictionRequireSeparateObservations(string mode)
    {
        var spec = new ValkeySentinelSpec { ReaderScaleMode = mode, ReadReplicas = 0 };
        var status = new ValkeySentinelStatus { ReadReplicas = 0 };
        var view = Sentinel();
        var reader = Node(null, 3, MemberTier.Reader);
        var stalled = reader with { Runtime = new Observation<ObservedNodeRuntime>.Unreachable("timeout") };
        PlanDecision Next(ObservedServiceSelectors? selectors, params ObservedMember[] retiring) => Plan(view with
        {
            Orphans = retiring,
            Health = retiring.Length == 0 ? TopologyHealthVerdict.Healthy : TopologyHealthVerdict.Degraded,
            Artifacts = Artifacts with { ServiceSelectors = selectors }
        }, spec, status: status);

        foreach (var member in new[] { stalled, reader })
        {
            var repair = Execute(Next(new(true, MemberRole.Reader), member), "ReaderScale");
            var step = Assert.IsType<ProjectInfrastructureStep>(Assert.Single(repair.Steps));
            Assert.Equal(MemberRole.Replica, step.ReadRole);
            Assert.Empty(step.Expectations);
            Assert.Equal(view.Core.Concat(view.Voters).Select(m => m.Name), repair.DesiredMembers.Select(m => m.Name));
        }

        Blocked(Next(null, reader), PlanBlockKind.AwaitingPodReadiness);
        Blocked(Next(new(true, MemberRole.Replica), reader), PlanBlockKind.AwaitingCoreReplicaEndpoint);
        var published = PublishedCore(view.Core[1]);
        Blocked(Next(published, stalled), PlanBlockKind.AwaitingPodReadiness);
        var eviction = Assert.IsType<EvictMemberPodStep>(Assert.Single(Execute(Next(published, reader), "ReaderScale").Steps));
        Assert.Equal(reader.Name, eviction.MemberName);
        Assert.Equal(reader.PodUid, eviction.ExpectedPodUid);
        Assert.Equal(reader.PvcUid, eviction.ExpectedPvcUid);
        Assert.Equal(PvcLifecycleTransition.WhenScaled, eviction.PvcTransition);
        Assert.IsType<PlanDecision.NoOp>(Next(published));
    }

    [Fact]
    public void RepairRespectsConsensusAndDoesNotBypassMixedScaleInGuards()
    {
        var reader = Node(null, 4, MemberTier.Reader) with { PodReady = false };
        var view = Sentinel() with
        {
            Orphans = [reader],
            Artifacts = Artifacts with { ServiceSelectors = new(true, MemberRole.Reader) }
        };
        Blocked(Plan(view with { ConsensusPrimaryMember = Unknown<string>() }), PlanBlockKind.AmbiguousTopology);
        Blocked(Plan(view with { Orphans = [reader, Node(null, 3)] }), PlanBlockKind.AwaitingPodReadiness);
        Assert.IsType<PlanDecision.Paused>(Plan(view, new() { Maintenance = new() { Paused = true } }));
        var held = Execute(Plan(view, policy: new() { ActiveBackupBarrierUid = "backup" }), "ConfigSync");
        var withdrawal = Assert.IsType<SyncRoleLabelStep>(Assert.Single(held.Steps));
        Assert.False(withdrawal.Serving);
        Assert.Equal(reader.PodUid, Assert.Single(withdrawal.Expectations).PodUid);
    }
}
