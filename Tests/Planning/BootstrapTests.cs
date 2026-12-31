using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using ValkeyCube.Tests.Observation;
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
    public async Task SentinelProjectsPrimaryAddressOnlyAfterDataThenStartsVoters()
    {
        var fixture = new ObservationFixture(false, populate: false);
        var target = fixture.Sentinel;
        PlanDecision Decide(ObservedSentinelTopology view) =>
            SentinelPlanner.Plan("cache", target.Spec!, target.Status, view, Now, new());
        var initial = Execute(Decide(await fixture.ObserveSentinel()), "Bootstrap");
        Assert.Null(initial.Single<ProjectFilesStep>().InitialSentinelPrimaryIp);
        Assert.Equal(3, initial.Steps.OfType<EnsureMemberStep>().Count());
        target.Status = new() { Phase = "Bootstrapping", Members = [.. initial.DesiredMembers], ReadyDataNodes = 3 };
        foreach (var step in initial.Steps.OfType<EnsureMemberStep>())
            fixture.Add(step.Member, ObservationFixture.Ip(step.Member.MemberId));
        var data = fixture.Nodes.ToArray();
        foreach (var (ip, node) in data.Skip(1))
            fixture.Nodes[ip] = node with { Role = new RoleInfo.Primary(0, []) };
        var snapshot = await fixture.ObserveSentinel();
        Assert.Equal(TopologyHealthVerdict.Unbootstrapped, snapshot.Health);
        var next = Execute(Decide(snapshot), "Bootstrap");
        Assert.Equal(snapshot.Core[0].PodIp, next.Single<ProjectFilesStep>().InitialSentinelPrimaryIp);
        Assert.Equal(2, next.Steps.OfType<ReplicaOfStep>().Count());
        Assert.Equal(3, next.Steps.OfType<EnsureMemberStep>().Count());
        target.Status.Members = [.. next.DesiredMembers];
        foreach (var (ip, node) in data) fixture.Nodes[ip] = node;
        foreach (var step in next.Steps.OfType<EnsureMemberStep>())
        {
            Assert.Equal(MemberTier.Sentinel, step.Member.Tier);
            fixture.Add(step.Member, ObservationFixture.Ip(3 + step.Member.MemberId));
        }
        var voters = fixture.Nodes.Skip(3).ToArray();
        foreach (var (ip, node) in voters.Skip(1)) fixture.Nodes[ip] = node with { Voter = null };
        var starting = await fixture.ObserveSentinel();
        Assert.Equal(TopologyHealthVerdict.Unbootstrapped, starting.Health);
        Blocked(Decide(starting), PlanBlockKind.AwaitingPodReadiness);
        foreach (var (ip, node) in voters) fixture.Nodes[ip] = node;
        var last = voters[^1].Value;
        fixture.Nodes[voters[^1].Key] = last with { Sentinel = last.Sentinel! with { Tilt = true } };
        Blocked(Decide(await fixture.ObserveSentinel()), PlanBlockKind.AwaitingPodReadiness);
        fixture.Nodes[voters[^1].Key] = last;
        var ready = await fixture.ObserveSentinel();
        Assert.IsType<Observation<string>.Known>(ready.ConsensusPrimaryMember);
        Assert.IsType<PlanDecision.NoOp>(Decide(ready));
    }

    [Theory]
    [InlineData("Bootstrapping")]
    [InlineData("Paused")]
    [InlineData("Degraded")]
    public void FirstConsensusHonorsElectedPrimaryAndWaitsForHealthyVoters(string phase)
    {
        var status = new ValkeySentinelStatus
        {
            Phase = phase,
            ReadySentinels = 1,
            Conditions = [new() { Type = "Bootstrapping", Status = "True" }]
        };
        var tilted = Sentinel(primary: 1, edit: m => m is { Tier: MemberTier.Sentinel, MemberId: 2 }
            ? m.With(m.Runtime() with { Vote = m.Runtime().Vote! with { Tilt = true } }) : m);
        Blocked(Plan(tilted, status: status), PlanBlockKind.AwaitingPodReadiness);
        Assert.IsType<PlanDecision.NoOp>(Plan(Sentinel(primary: 1), status: status));
    }

    private static PlanningPolicyContext Restore(int count = 3, bool full = true)
    {
        var shards = Enumerable.Range(0, count).Select(i => new ShardBackupArtifact($"source-{i}", "key", 1, "hash",
            "id", 1, count == 1 ? [] : i switch
            {
                0 => [new(0, 5461)],
                1 => [new(5462, 10922)],
                2 when full => [new(10923, 16383)],
                _ => []
            })).ToArray();
        var manifest = new BackupManifest(ValkeyToolContract.ContractVersion, "uid", "source", Now,
            count == 1 ? ValkeyToolContract.SentinelTopology : ValkeyToolContract.ClusterTopology, count, shards);
        return new() { ColdRestore = new("restore", manifest, new() { Bucket = "bucket" }, "prefix", "digest") };
    }

    [Theory]
    [InlineData(3)]
    [InlineData(4)]
    public void RestoreMapsOnlyOriginalPrimariesAndRetriesTheirMissingSlots(int count)
    {
        var spec = new ValkeyClusterSpec { Shards = count, Placement = new() { StrictZoneQuorum = false }, Bootstrap = new() { RestoreName = "restore" } };
        var first = Execute(Plan(Fresh(count, false), spec, Restore()), "Restore");
        var ensures = first.Steps.OfType<EnsureMemberStep>().ToArray();
        Assert.Equal(count * 2, ensures.Length);
        foreach (var s in ensures)
            if (s.Member.ShardId < 3 && s.Member.Role == MemberRole.Primary)
                Assert.Equal($"source-{s.Member.ShardId}", s.ColdRestore!.SourceShardId);
            else Assert.Null(s.ColdRestore);

        var snapshot = Fresh(count, true) with
        {
            AssignedSlotCount = 10923,
            SlotsByNativeId = Cluster().SlotsByNativeId.Take(2).ToDictionary()
        };
        var next = Execute(Plan(snapshot, spec, Restore()), "Restore");
        var add = next.Steps.OfType<ClusterAddSlotsRangeStep>().ToArray();
        Assert.Equal(Enumerable.Range(10923, 5461), add.SelectMany(s => s.SlotRanges)
            .SelectMany(r => Enumerable.Range(r.Start, r.End - r.Start + 1)));
        Assert.Equal("db-vkc-s2-0", Assert.Single(add).TargetMember);
        Assert.Equal(new SlotRange(10923, 16383), Assert.Single(add[0].SlotRanges));
    }

    [Theory]
    [InlineData(3)]
    [InlineData(5)]
    public void S3RestoreAssignsAllManifestSlotsBeforeConvergence(int count)
    {
        var spec = new ValkeyClusterSpec { Shards = count, Bootstrap = new() { RestoreName = "restore" } };
        var input = Restore();
        var plan = Execute(Plan(Fresh(count, true), spec, input), "Restore");
        var assignments = plan.Steps.OfType<ClusterAddSlotsRangeStep>().ToArray();
        Assert.Equal(3, assignments.Length);
        for (int i = 0; i < 3; i++)
        {
            Assert.Equal($"db-vkc-s{i}-0", assignments[i].TargetMember);
            Assert.Equal(input.ColdRestore!.Manifest.Shards[i].Slots, assignments[i].SlotRanges);
        }
        var done = Cluster(count, allocated: 3);
        Assert.IsType<PlanDecision.NoOp>(Plan(done, spec, input));
        if (count == 5)
        {
            var scale = Execute(Plan(done, spec, status: new() { CompletedRestoreUid = "done", CurrentShards = 5 }), "ShardScaleOut");
            Assert.Equal(["db-vkc-s3-0", "db-vkc-s4-0"], scale.Steps.Take(2).Cast<ClusterMigrateSlotsStep>().Select(s => s.TargetPrimaryMember));
        }
        var unhealthy = Cluster(count, allocated: 3, edit: m => m.With(m.Runtime() with { ClusterState = "fail" }));
        Blocked(Plan(unhealthy, spec, input), PlanBlockKind.AwaitingPodReadiness);
        var wrong = Fresh(count, true) with
        {
            AssignedSlotCount = 1,
            SlotsByNativeId = new Dictionary<string, IReadOnlyList<SlotRange>> { ["db-vkc-s1-0"] = [new(0, 0)] }
        };
        Blocked(Plan(wrong, spec, input), PlanBlockKind.AmbiguousTopology);
    }

    [Fact]
    public async Task RestoreRequiresStagingCapacityAndOneSentinelArtifact()
    {
        var bootstrap = new ValkeyBootstrapSpec { RestoreName = "restore" };
        var spec = new ValkeyClusterSpec { Bootstrap = bootstrap };
        Blocked(Plan(Fresh(3, false), spec), PlanBlockKind.AwaitingBootstrapRestore);
        Blocked(Plan(Fresh(3, false), spec, Restore(4)), PlanBlockKind.AwaitingBootstrapRestore);
        Blocked(Plan(Fresh(3, false), spec, Restore(full: false)), PlanBlockKind.AwaitingBootstrapRestore);
        Blocked(Plan(Fresh(3, false), spec, Restore(1)), PlanBlockKind.AwaitingBootstrapRestore);
        var sentinel = await new ObservationFixture(false, populate: false).ObserveSentinel();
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
        var input = new PlanningPolicyContext
        {
            ColdRestore = Restore().ColdRestore! with { Spool = new() { SizeLimit = "50Gi" }, ToolImage = "tool:v2" }
        };
        var plan = Execute(Plan(Fresh(3, false), spec, input), "Restore");
        var step = plan.Steps.OfType<EnsureMemberStep>().First();
        Assert.Equal("tool:v2", step.ColdRestore!.ToolImage);
        Assert.Equal("50Gi", step.ColdRestore.Spool!.SizeLimit);
        var id = step.StepId;
        input.ColdRestore!.S3.Bucket = "other";
        step.ColdRestore!.S3.Bucket = "changed";
        Assert.Equal("bucket", step.ColdRestore.S3.Bucket);
        Assert.Equal(id, step.StepId);
        Assert.NotEqual(plan.PlanDigest, Execute(Plan(Fresh(3, false), spec, input), "Restore").PlanDigest);
    }

    [Fact]
    public void IncompleteCoverageRequiresEvidenceOfUnfinishedBootstrap()
    {
        var partial = Fresh(3, true) with
        {
            Health = TopologyHealthVerdict.Degraded,
            AssignedSlotCount = 5462,
            UnassignedSlotRanges = [new(5462, 16383)],
            SlotsByNativeId = Cluster().SlotsByNativeId.Take(1).ToDictionary()
        };
        Blocked(Plan(partial), PlanBlockKind.AmbiguousTopology);
        Blocked(Plan(partial, status: new() { Phase = "Degraded" }), PlanBlockKind.AmbiguousTopology);
        Blocked(Plan(partial, status: new()
        {
            Phase = "Bootstrapping",
            Conditions = [new() { Type = "Bootstrapping", Status = "False" }]
        }), PlanBlockKind.AmbiguousTopology);
        Blocked(Plan(partial, status: new() { Phase = "Bootstrapping", ReadyShards = 1 }),
            PlanBlockKind.AmbiguousTopology);
        Blocked(Plan(partial, status: new() { Phase = "Bootstrapping", CompletedRestoreUid = "done" }),
            PlanBlockKind.AmbiguousTopology);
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
