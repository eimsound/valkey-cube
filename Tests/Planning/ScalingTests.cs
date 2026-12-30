using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;
using static ValkeyCube.Planning.PlanBlockKind;

namespace ValkeyCube.Tests.Planning;

public class ScalingTests
{
    private static ValkeyClusterSpec Spec(int count) => new() { Shards = count, Placement = new() { StrictZoneQuorum = false } };

    [Fact]
    public void ReadersScaleIndependentlyAndRemoveHighestIdsFirst()
    {
        var spec = new ValkeyClusterSpec { ReadReplicas = 4 };
        var initial = Execute(Plan(Cluster(), spec), "ReaderScale");
        var pool = initial.Steps.OfType<EnsureMemberStep>().Select(s => s.Member).ToArray();
        Assert.Equal([0, 1, 2, 0], pool.Select(m => m.ShardId));
        Assert.Equal([2, 3, 4, 5], pool.Select(m => m.MemberId));
        var joined = Cluster(readers: 4, edit: m => m.Tier == MemberTier.Reader ?
            m.With(m.Runtime() with { Role = ObservedNodeRole.Primary, PrimaryEndpoint = null }) : m);
        var coordinator = joined.Shards[0].Members[0];
        ((HashSet<string>)coordinator.Runtime().KnownClusterNodeIds).ExceptWith(joined.Readers.Select(m => m.Name));
        var attach = Execute(Plan(joined, spec, status: new() { ReadReplicas = 0 }), "ReaderScale");
        Assert.Equal(4, attach.Steps.OfType<ClusterMeetStep>().Count());
        Assert.Equal(4, attach.Steps.OfType<ClusterReplicateStep>().Count());

        var full = Cluster(readers: 4);
        spec.ReadReplicas = 1;
        var down = Execute(Plan(full with { Readers = [full.Readers[0]], Orphans = full.Readers.Skip(1).ToArray() }, spec), "ReaderScale");
        Assert.Equal(full.Readers.Reverse().Take(3).Select(m => m.Name), down.Steps.OfType<EvictMemberPodStep>().Select(s => s.MemberName));
        Assert.All(down.Steps.Chunk(2), pair =>
        {
            var forget = Assert.IsType<ClusterForgetStep>(pair[0]);
            var evict = Assert.IsType<EvictMemberPodStep>(pair[1]);
            Assert.Equal(evict.MemberName, forget.ForgottenNativeId);
            Assert.DoesNotContain(evict.MemberName, forget.SurvivingRecipientMembers);
            Assert.Equal(PvcLifecycleTransition.WhenScaled, evict.PvcTransition);
        });
    }

    [Fact]
    public void SentinelReadersFollowObservedPrimary()
    {
        var spec = new ValkeySentinelSpec { ReadReplicas = 1 };
        var snapshot = Sentinel(1);
        var reader = Execute(Plan(snapshot, spec), "ReaderScale").Single<EnsureMemberStep>();
        var m = Node(null, reader.Member.MemberId, MemberTier.Reader);
        var step = Execute(Plan(snapshot with { Readers = [m] }, spec, status: new() { ReadReplicas = 0 }), "ReaderScale")
            .Single<ReplicaOfStep>();
        Assert.Equal(snapshot.Core[1].PodAddress, step.PrimaryEndpoint!.Host);
    }

    [Fact]
    public void AutoscalingRequiresSustainedDemandCooldownAndOptIn()
    {
        var spec = new ValkeyShardAutoscalingSpec { Enabled = true };
        var zones = new ValkeyPlacementSpec { PreferredZones = ["a", "b", "c"] };
        var hot = new PlanningPolicyContext { UtilizationHistory = [new(Now.AddMinutes(-10), 80, 0), new(Now, 0, 90)] };
        ShardRecommendation Evaluate(PlanningPolicyContext policy, int count = 3) =>
            ShardAutoscalingPlanner.Evaluate(spec, count, zones, Now, policy);
        Assert.Equal(5, Assert.IsType<ShardRecommendation.Scale>(Evaluate(hot)).TargetShards);
        Assert.IsType<ShardRecommendation.Hold>(Evaluate(hot with { LastScaleAt = Now }));
        Assert.IsType<ShardRecommendation.Hold>(Evaluate(hot with { UtilizationHistory = [new(Now, 90, 90)] }));
        Assert.IsType<ShardRecommendation.Hold>(Evaluate(hot with
        {
            UtilizationHistory = [.. hot.UtilizationHistory, new(Now.AddMinutes(-1), 60, 50)]
        }));
        var cold = hot with { UtilizationHistory = [new(Now.AddHours(-1), 25, 20), new(Now, 25, 20)] };
        Assert.IsType<ShardRecommendation.Hold>(Evaluate(cold, 5));
        spec.AllowAutomaticScaleIn = true;
        Assert.Equal(3, Assert.IsType<ShardRecommendation.Scale>(Evaluate(cold, 5)).TargetShards);
        Assert.IsType<ShardRecommendation.Hold>(Evaluate(cold));
        Assert.IsType<ShardRecommendation.Hold>(Evaluate(hot, spec.MaxShards));
    }

    [Fact]
    public void PhysicalQuorumGateIncludesIntermediateCountsInBothDirections()
    {
        Assert.True(ShardAutoscalingPlanner.ZoneSafe(3, 3));
        Assert.False(ShardAutoscalingPlanner.ZoneSafe(4, 3));
        Assert.True(ShardAutoscalingPlanner.ZoneSafe(5, 3));
        Blocked(Plan(Cluster(), new() { Shards = 4 }), ZoneQuorumUnsafe);
        Blocked(Plan(Cluster(), new() { Shards = 5 }), ZoneQuorumUnsafe);
        Blocked(Plan(Cluster(5)), ZoneQuorumUnsafe);
        Blocked(Plan(Cluster(), new() { Placement = new() { PreferredZones = ["a", "b"] } }), ZoneQuorumUnsafe);
    }

    [Fact]
    public void ScaleOutAllocatesMonotonicShardIdAndKeepsOldMembership()
    {
        var plan = Execute(Plan(Cluster(), Spec(4), status: new() { CurrentShards = 3, NextShardId = 7 }), "ShardScaleOut");
        Assert.Equal(8, plan.NextShardId);
        Assert.Equal([0, 1, 2, 7], plan.Single<ProjectInfrastructureStep>().ActiveShardIds);
        Assert.Equal([7, 7], plan.Steps.OfType<EnsureMemberStep>().Select(s => s.Member.ShardId));
    }

    [Theory]
    [InlineData(3, 4, 1024)]
    [InlineData(3, 7, 131)]
    [InlineData(7, 11, 107)]
    [InlineData(4, 3, 101)]
    [InlineData(7, 5, 512)]
    public void EveryMigrationMaintainsUniqueOwnershipAndBalancesAllSlots(int from, int to, int batch)
    {
        var snapshot = Cluster(Math.Max(from, to), allocated: from);
        var plan = Execute(Plan(snapshot, Spec(to), new() { MaxSlotsPerBatch = batch }, new() { CurrentShards = from }),
            from > to ? "ShardScaleIn" : "ShardScaleOut");
        var owners = new Dictionary<int, string>();
        foreach (var (id, ranges) in snapshot.SlotsByNativeId)
            foreach (var r in ranges)
                for (int i = r.Start; i <= r.End; i++) owners.Add(i, id);

        Assert.All(plan.Steps, step =>
        {
            var move = Assert.IsType<ClusterMigrateSlotsStep>(step);
            Assert.Equal(10, move.ExpectedEpoch);
            Assert.InRange(move.SlotRanges.Sum(r => r.End - r.Start + 1), 1, batch);
            foreach (var r in move.SlotRanges)
                for (int i = r.Start; i <= r.End; i++)
                {
                    Assert.Equal(move.ExpectedSourceNativeId, owners[i]);
                    owners[i] = move.ExpectedTargetNativeId;
                }
        });
        Assert.Equal(16384, owners.Count);
        var counts = owners.Values.GroupBy(s => s).Select(g => g.Count()).ToArray();
        Assert.Equal(to, counts.Length);
        Assert.InRange(counts.Max() - counts.Min(), 0, 1);
    }

    [Theory]
    [InlineData(null, null, null, null, false)]
    [InlineData(100, 150, null, null, false)]
    [InlineData(100, 150, null, "1Ki", true)]
    [InlineData(100, 150, 1000, "200", false)]
    [InlineData(100, 740, 1000, null, false)]
    [InlineData(740, 100, 1000, null, false)]
    [InlineData(100, 150, 1000, null, true)]
    public void AllDestinationsMustFitBeforeFirstMigration(int? used, int? rss, int? max, string? limit, bool safe)
    {
        var spec = Spec(3);
        if (limit != null) spec.Pod.Resources = new() { Limits = new() { ["memory"] = limit } };
        var snapshot = Cluster(4, edit: m => m.ShardId == 2 ? m.With(m.Runtime() with
        {
            Memory = used.HasValue ? new(used.Value, rss!.Value, max) : null
        }) : m);
        var observed = snapshot with { Shards = snapshot.Shards.Take(3).ToArray(), Orphans = snapshot.Shards[3].Members };
        var result = Plan(observed, spec);
        if (safe) Assert.NotEmpty(Execute(result, "ShardScaleIn").Steps.OfType<ClusterMigrateSlotsStep>());
        else Blocked(result, MemoryCeilingExceeded);
    }

    [Fact]
    public void DrainedOrphanShardForgetsAndEvictsReplicaBeforePrimary()
    {
        var snapshot = Cluster(4, allocated: 3);
        var drained = snapshot.Shards[3].Members;
        var plan = Execute(Plan(snapshot with { Shards = snapshot.Shards.Take(3).ToArray(), Orphans = drained }, Spec(3)), "ShardScaleIn");
        Assert.Equal(4, plan.Steps.Count);
        foreach (var (m, pair) in drained.Reverse().Zip(plan.Steps.Chunk(2)))
        {
            var forget = Assert.IsType<ClusterForgetStep>(pair[0]);
            Assert.Equal(m.Name, forget.ForgottenNativeId);
            Assert.Equal(6, forget.SurvivingRecipientMembers.Count);
            var evict = Assert.IsType<EvictMemberPodStep>(pair[1]);
            Assert.Equal(m.PodUid, evict.ExpectedPodUid);
            Assert.Equal(PvcLifecycleTransition.WhenScaled, evict.PvcTransition);
        }
    }
}
