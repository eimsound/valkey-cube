using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;
using static ValkeyCube.Planning.PlanBlockKind;

namespace ValkeyCube.Tests.Planning;

public class PlacementTests
{
    private static ValkeyClusterSpec HostnamePlacement() => new()
    {
        Placement = new() { TopologyKey = "kubernetes.io/hostname", StrictZoneQuorum = false }
    };

    private static ObservedMember OnHost(ObservedMember m) =>
        m with { Zone = Known(m.MemberId == 1 ? "node2" : "node1") };

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void BootstrapCountsConstrainedShardsBeforeChoosingSlotOwners(bool allSplit)
    {
        var view = Cluster(allocated: 0, edit: m =>
            (allSplit || m.ShardId == 0 ? OnHost(m) : m with { Zone = Known("node1") })
            .With(m.Runtime() with { Role = ObservedNodeRole.Primary, PrimaryEndpoint = null }));
        view = view with { Shards = view.Shards.Select(s => s with { PrimaryMember = Unknown<string>() }).ToArray() };
        var plan = Execute(Plan(view, HostnamePlacement()), "Bootstrap");
        var owners = plan.Steps.OfType<ClusterAddSlotsRangeStep>().Select(s => s.TargetMember).ToArray();
        var members = view.Shards.SelectMany(s => s.Members).ToDictionary(m => m.Name);
        Assert.Equal(3, owners.Length);
        Assert.Single(owners, name => members[name].Zone == Known("node2"));
        Assert.All(plan.Steps.OfType<ClusterReplicateStep>(), s => Assert.Contains(s.PrimaryMember, owners));
        Assert.DoesNotContain(plan.Steps, s => s is ControlledClusterFailoverStep or EvictMemberPodStep);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ConcentratedPrimariesUseOneGuardedSwitchEvenWithColocatedReaders(bool preferFirstHost)
    {
        var spec = HostnamePlacement();
        spec.ReadersPerShard = 2;
        if (preferFirstHost) spec.Placement.PreferredZones = ["node1"];
        var view = Cluster(readers: 6, edit: OnHost);
        var target = view.Shards[1].Members[1];
        var policy = new PlanningPolicyContext { HealthHistory = [new(target.Name, Now.AddMinutes(-5), true)] };
        Blocked(Plan(view, spec), Stabilizing);
        Blocked(Plan(view, spec, policy with { LastFailoverAt = Now }), CooldownActive);
        Blocked(Plan(view, spec, policy with { FlapHistory = [Now, Now] }), FlapCircuitOpen);
        var plan = Execute(Plan(view, spec, policy), "Failback");
        var step = Assert.IsType<ControlledClusterFailoverStep>(Assert.Single(plan.Steps));
        Assert.Equal(target.Name, step.TargetReplicaMember);
        Assert.Equal(view.Shards[1].Members[0].Name, step.CurrentPrimaryMember);
        Assert.Equal(10, step.ExpectedEpoch);
        var balanced = Cluster(readers: 6, edit: OnHost, promotedShard: 1);
        var stableFormerPrimary = new PlanningPolicyContext { HealthHistory = [new(step.CurrentPrimaryMember, Now.AddMinutes(-5), true)] };
        Assert.IsType<PlanDecision.NoOp>(Plan(balanced, spec, stableFormerPrimary));
        spec.Placement.Failback.Enabled = false;
        Assert.IsType<PlanDecision.NoOp>(Plan(view, spec, policy));
    }

    [Fact]
    public void BalancedHostsDoNotTradeTheExtraPrimaryForMemberZero()
    {
        var view = Cluster(promotedShard: 0, edit: m => m.ShardId == 1
            ? m with { Zone = Known(m.MemberId == 0 ? "node2" : "node1") } : OnHost(m));
        var old = view.Shards[0].Members[0];
        var policy = new PlanningPolicyContext { HealthHistory = [new(old.Name, Now.AddMinutes(-5), true)] };
        Assert.IsType<PlanDecision.NoOp>(Plan(view, HostnamePlacement(), policy));
    }

    [Fact]
    public void IncompletePrimaryLocationsCannotProveAnImprovement()
    {
        var view = Cluster(edit: m => m is { ShardId: 2, MemberId: 0 }
            ? m with { Zone = Unknown<string>() } : OnHost(m));
        var target = view.Shards[0].Members[1];
        var policy = new PlanningPolicyContext { HealthHistory = [new(target.Name, Now.AddMinutes(-5), true)] };
        Assert.IsType<PlanDecision.NoOp>(Plan(view, HostnamePlacement(), policy));
    }

    [Fact]
    public void UnreachableSpreadOnlyBlocksStrictPlacement()
    {
        // Only the singleton primary has a replica on the empty host.
        var view = Cluster(edit: m => m with
        {
            Zone = Known(m.ShardId != 2 ? "node1" : m.MemberId == 0 ? "node2" : "node3")
        });
        var spec = HostnamePlacement();
        Assert.IsType<PlanDecision.NoOp>(Plan(view, spec));
        spec.Placement.StrictZoneQuorum = true;
        Blocked(Plan(view, spec), ZoneQuorumUnsafe);
    }

    [Fact]
    public void TwoHostsStillCannotMeetStrictQuorum()
    {
        var spec = HostnamePlacement();
        spec.Placement.StrictZoneQuorum = true;
        Blocked(Plan(Cluster(edit: OnHost), spec), ZoneQuorumUnsafe);
    }
}
