using k8s.Models;
using KubeMachinery.Serialization;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Workloads;

public class PlacementTests
{
    private const string Host = "kubernetes.io/hostname";

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ReaderPreferenceCountsOtherShardsWithoutHardeningSpread(bool strict)
    {
        var target = BuilderTests.Target();
        target.Placement.TopologyKey = Host;
        target.Placement.StrictZoneQuorum = strict;
        target.Placement.PreferredZones = ["node1", "node2", "node3"];
        target.Placement.SpreadMaxSkew = 2;
        var pod = PodBuilder.Build(target, new(MemberRole.Reader, 3, 1, 1), new("", ""));
        var spec = KubeJsonSerializer.Deserialize<V1Pod>(KubeJsonSerializer.Serialize(pod))!.Spec;
        var spread = Assert.Single(spec.TopologySpreadConstraints!);
        Assert.Equal(Host, spread.TopologyKey);
        Assert.Equal(2, spread.MaxSkew);
        Assert.Equal(strict ? "DoNotSchedule" : "ScheduleAnyway", spread.WhenUnsatisfiable);
        Assert.Equal(WorkloadLabels.Selector(target, MemberTier.Reader, strict ? 1 : null), spread.LabelSelector.MatchLabels);
        var otherShard = WorkloadLabels.Member(target, new(MemberRole.Reader, 2, 1, 0));
        bool MatchesOtherReader(V1LabelSelector selector) =>
            selector.MatchLabels.All(pair => otherShard.GetValueOrDefault(pair.Key) == pair.Value);
        Assert.Equal(!strict, MatchesOtherReader(spread.LabelSelector));
        var affinity = spec.Affinity!.PodAntiAffinity!;
        Assert.Null(affinity.RequiredDuringSchedulingIgnoredDuringExecution);
        var term = Assert.Single(affinity.PreferredDuringSchedulingIgnoredDuringExecution!).PodAffinityTerm!;
        Assert.Equal(Host, term.TopologyKey);
        Assert.True(MatchesOtherReader(term.LabelSelector));
        Assert.Equal(WorkloadLabels.Selector(target, MemberTier.Reader), term.LabelSelector.MatchLabels);
    }

    [Theory]
    [InlineData(MemberRole.Primary)]
    [InlineData(MemberRole.Replica)]
    public void PrimaryPreferenceIsSecondaryToShardSeparation(MemberRole role)
    {
        var target = BuilderTests.Target();
        target.Placement.TopologyKey = Host;
        target.Placement.StrictZoneQuorum = false;
        var spec = PodBuilder.Build(target, new(role, 0, 1, 1), new("", "")).Spec!;
        var spread = Assert.Single(spec.TopologySpreadConstraints!);
        Assert.Equal("ScheduleAnyway", spread.WhenUnsatisfiable);
        Assert.Equal(WorkloadLabels.Selector(target, MemberTier.Core, 1), spread.LabelSelector!.MatchLabels);
        var affinity = spec.Affinity!.PodAntiAffinity!;
        Assert.Null(affinity.RequiredDuringSchedulingIgnoredDuringExecution);
        var terms = affinity.PreferredDuringSchedulingIgnoredDuringExecution!;
        Assert.All(terms, t => Assert.Equal(Host, t.PodAffinityTerm!.TopologyKey));
        var shard = Assert.Single(terms, t => t.PodAffinityTerm!.LabelSelector!.MatchLabels!.ContainsKey(WorkloadLabels.ShardId));
        Assert.Equal(spread.LabelSelector.MatchLabels, shard.PodAffinityTerm!.LabelSelector!.MatchLabels);
        if (role == MemberRole.Replica) Assert.Single(terms);
        else
        {
            var secondary = Assert.Single(terms, t => t != shard);
            Assert.True(secondary.Weight > 0 && secondary.Weight < shard.Weight);
            var labels = WorkloadLabels.Selector(target, MemberTier.Core);
            labels[WorkloadLabels.Role] = "primary";
            Assert.Equal(labels, secondary.PodAffinityTerm!.LabelSelector!.MatchLabels);
        }
    }
}
