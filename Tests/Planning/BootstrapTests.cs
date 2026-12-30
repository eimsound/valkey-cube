using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Planning;

public class BootstrapTests
{
    private static ObservedClusterTopology Fresh(int count, bool ready)
    {
        var snapshot = Cluster(ready ? count : 0, allocated: 0, edit: m => m.With(m.Runtime() with
        {
            KnownClusterNodeIds = new HashSet<string> { m.Name },
            Role = ObservedNodeRole.Primary,
            PrimaryEndpoint = null
        }));
        return snapshot with
        {
            Health = TopologyHealthVerdict.Unbootstrapped,
            Shards = snapshot.Shards.Select(s => s with { PrimaryMember = Unknown<string>() }).ToArray()
        };
    }

    [Fact]
    public void InfrastructureBeforeMembersThenNumericMeetSlotsReplicationAndLabels()
    {
        var initial = Execute(Plan(Fresh(3, false)), "Bootstrap");
        Assert.Equal([0, 1, 2], Assert.IsType<ProjectInfrastructureStep>(initial.Steps[0]).ActiveShardIds);
        Assert.IsType<ProjectFilesStep>(initial.Steps[1]);
        Assert.Equal(6, initial.Steps.OfType<EnsureMemberStep>().Count());
        Assert.Equal(3, initial.NextShardId);
        var plan = Execute(Plan(Fresh(3, true)), "Bootstrap");
        Assert.Equal(5, plan.Steps.OfType<ClusterMeetStep>().Count());
        Assert.All(plan.Steps.OfType<ClusterMeetStep>(), step =>
        {
            Assert.Equal(step.PeerNumericIp.ToString(), step.Expectations[1].NumericAddress);
            Assert.Equal(6379, step.PeerPort);
        });
        Assert.Equal([new SlotRange(0, 5461), new(5462, 10922), new(10923, 16383)],
            plan.Steps.OfType<ClusterAddSlotsRangeStep>().SelectMany(s => s.SlotRanges));
        Assert.Equal(3, plan.Steps.OfType<ClusterReplicateStep>().Count());
        Assert.IsType<SyncRoleLabelStep>(plan.Steps.Last());
    }

    [Fact]
    public void DeterministicHundredRunsWithIndependentApiSnapshots()
    {
        var snapshot = Fresh(3, true);
        var first = Execute(Plan(snapshot), "Bootstrap");
        Assert.Matches("^[0-9a-f]{64}$", first.PlanDigest);
        var ids = first.Steps.Select(s => s.StepId).ToArray();
        Assert.Equal(ids.Length, ids.Distinct().Count());
        first.DesiredMembers[0].Name = "mutated";
        Assert.NotEqual("mutated", first.DesiredMembers[0].Name);
        for (int i = 0; i < 100; i++)
        {
            var next = Execute(Plan(snapshot), "Bootstrap");
            Assert.Equal(first.PlanDigest, next.PlanDigest);
            Assert.Equal(ids, next.Steps.Select(s => s.StepId));
        }
    }

    [Fact]
    public void SentinelProjectsPrimaryAddressOnlyAfterDataThenStartsVoters()
    {
        var snapshot = Sentinel(edit: m => m.Tier == MemberTier.Sentinel ? m :
            m.With(m.Runtime() with { Role = ObservedNodeRole.Primary, PrimaryEndpoint = null })) with
        {
            Health = TopologyHealthVerdict.Unbootstrapped,
            Voters = [],
            ConsensusPrimaryMember = Unknown<string>()
        };
        var initial = Execute(Plan(snapshot with { Core = [] }), "Bootstrap");
        Assert.Null(initial.Single<ProjectFilesStep>().InitialSentinelPrimaryIp);
        Assert.Equal(3, initial.Steps.OfType<EnsureMemberStep>().Count());
        var next = Execute(Plan(snapshot), "Bootstrap");
        Assert.Equal(snapshot.Core[0].PodIp, next.Single<ProjectFilesStep>().InitialSentinelPrimaryIp);
        Assert.Equal(2, next.Steps.OfType<ReplicaOfStep>().Count());
        Assert.Equal(3, next.Steps.OfType<EnsureMemberStep>().Count());
        Assert.All(next.Steps.TakeLast(3), s => Assert.Equal(MemberTier.Sentinel, Assert.IsType<EnsureMemberStep>(s).Member.Tier));
    }

    private static PlanningPolicyContext Restore(int count = 3)
    {
        var shards = Enumerable.Range(0, count).Select(i => new ShardBackupArtifact($"source-{i}", "key", 1, "hash",
            "id", 1, i switch { 0 => [new(0, 5461)], 1 => [new(5462, 10922)], _ => [] })).ToArray();
        return new() { ColdRestore = new("restore", new(1, "uid", "source", Now, shards), new() { Bucket = "bucket" }, "prefix", "digest") };
    }

    [Theory]
    [InlineData(3)]
    [InlineData(4)]
    public void RestoreMapsOnlyOriginalPrimariesAndPartitionsExactDifference(int count)
    {
        var spec = new ValkeyClusterSpec { Shards = count, Placement = new() { StrictZoneQuorum = false }, Bootstrap = new() { RestoreName = "restore" } };
        var first = Execute(Plan(Fresh(count, false), spec, Restore()), "Restore");
        var ensures = first.Steps.OfType<EnsureMemberStep>().ToArray();
        Assert.Equal(count * 2, ensures.Length);
        foreach (var s in ensures)
            if (s.Member.ShardId < 3 && s.Member.Role == MemberRole.Primary)
                Assert.Equal($"source-{s.Member.ShardId}", s.ColdRestore!.SourceShardId);
            else Assert.Null(s.ColdRestore);

        var next = Execute(Plan(Fresh(count, true), spec, Restore()), "Restore");
        var add = next.Steps.OfType<ClusterAddSlotsRangeStep>().ToArray();
        Assert.Equal(Enumerable.Range(10923, 5461), add.SelectMany(s => s.SlotRanges)
            .SelectMany(r => Enumerable.Range(r.Start, r.End - r.Start + 1)));
        Assert.Equal($"db-vkc-s{count - 1}-0", Assert.Single(add).TargetMember);
        Assert.Equal(new SlotRange(10923, 16383), Assert.Single(add[0].SlotRanges));
    }

    [Fact]
    public void RestoreRequiresStagingCapacityAndOneSentinelArtifact()
    {
        var bootstrap = new ValkeyBootstrapSpec { RestoreName = "restore" };
        var spec = new ValkeyClusterSpec { Bootstrap = bootstrap };
        Blocked(Plan(Fresh(3, false), spec), PlanBlockKind.AwaitingBootstrapRestore);
        Blocked(Plan(Fresh(3, false), spec, Restore(4)), PlanBlockKind.AwaitingBootstrapRestore);
        var sentinel = Sentinel() with { Health = TopologyHealthVerdict.Unbootstrapped, Core = [], Voters = [], ConsensusPrimaryMember = Unknown<string>() };
        var target = new ValkeySentinelSpec { Bootstrap = bootstrap };
        Blocked(Plan(sentinel, target, Restore()), PlanBlockKind.AwaitingBootstrapRestore);
        var steps = Execute(Plan(sentinel, target, Restore(1)), "Restore").Steps;
        Assert.Single(steps.OfType<EnsureMemberStep>(), s => s.ColdRestore != null);
        Assert.IsType<PlanDecision.NoOp>(Plan(Cluster(), spec, status: new() { CompletedRestoreUid = "done" }));
    }

    [Fact]
    public void ColdRestoreOptionsAndDigestAreIsolatedFromCallerMutation()
    {
        var spec = new ValkeyClusterSpec { Bootstrap = new() { RestoreName = "restore" } };
        var input = Restore();
        var plan = Execute(Plan(Fresh(3, false), spec, input), "Restore");
        var step = plan.Steps.OfType<EnsureMemberStep>().First();
        var id = step.StepId;
        input.ColdRestore!.S3.Bucket = "other";
        step.ColdRestore!.S3.Bucket = "changed";
        Assert.Equal("bucket", step.ColdRestore.S3.Bucket);
        Assert.Equal(id, step.StepId);
        Assert.NotEqual(plan.PlanDigest, Execute(Plan(Fresh(3, false), spec, input), "Restore").PlanDigest);
    }

    [Fact]
    public void BootstrapResumesWithoutReassigningObservedSlots()
    {
        var snapshot = Fresh(3, true);
        var first = snapshot.Shards[0].Members[0];
        var partial = snapshot with
        {
            AssignedSlotCount = 5462,
            UnassignedSlotRanges = [new(5462, 16383)],
            SlotsByNativeId = new Dictionary<string, IReadOnlyList<SlotRange>> { [first.Name] = [new(0, 5461)] }
        };
        var plan = Execute(Plan(partial), "Bootstrap");
        Assert.Equal([new SlotRange(5462, 10922), new(10923, 16383)],
            plan.Steps.OfType<ClusterAddSlotsRangeStep>().SelectMany(s => s.SlotRanges));
    }
}
