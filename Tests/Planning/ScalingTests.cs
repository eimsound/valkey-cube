using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using ValkeyCube.Tests.Observation;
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
        var memoryOnly = cold with { UtilizationHistory = [new(Now.AddHours(-1), 25), new(Now, 25)] };
        Assert.Equal(3, Assert.IsType<ShardRecommendation.Scale>(Evaluate(memoryOnly, 5)).TargetShards);
        Assert.IsType<ShardRecommendation.Hold>(Evaluate(memoryOnly with
        {
            UtilizationHistory = [.. memoryOnly.UtilizationHistory, new(Now.AddMinutes(-1), 25, 95)]
        }, 5));
        Assert.IsType<ShardRecommendation.Hold>(Evaluate(cold));
        Assert.IsType<ShardRecommendation.Hold>(Evaluate(hot, spec.MaxShards));
    }

    [Fact]
    public void StrictQuorumUsesTargetPlacementAndMinimizesFourVoterWindow()
    {
        Assert.True(ShardAutoscalingPlanner.ZoneSafe(3, 3));
        Assert.False(ShardAutoscalingPlanner.ZoneSafe(4, 3));
        Assert.True(ShardAutoscalingPlanner.ZoneSafe(5, 3));
        Blocked(Plan(Cluster(), new() { Shards = 4 }), ZoneQuorumUnsafe);
        var spec = new ValkeyClusterSpec { Shards = 5 };
        var provision = Execute(Plan(Cluster(), spec), "ShardScaleOut");
        Assert.Equal([3, 3, 4, 4], provision.Steps.OfType<EnsureMemberStep>().Select(s => s.Member.ShardId));
        var up = Execute(Plan(Cluster(5, allocated: 3), spec), "ShardScaleOut")
            .Steps.Cast<ClusterMigrateSlotsStep>().ToArray();
        Assert.Equal(["db-vkc-s3-0", "db-vkc-s4-0"], up.Take(2).Select(s => s.TargetPrimaryMember));
        var down = Execute(Plan(Cluster(5)), "ShardScaleIn").Steps.Cast<ClusterMigrateSlotsStep>().ToArray();
        Assert.Equal(["db-vkc-s3-0", "db-vkc-s4-0"], down.TakeLast(2).Select(s => s.SourcePrimaryMember));
        Assert.All(up.Take(2).Concat(down.TakeLast(2)), step =>
        {
            var range = Assert.Single(step.SlotRanges);
            Assert.Equal(range.Start, range.End);
        });
        var skewed = Cluster(5, allocated: 3, edit: m => m.ShardId >= 3 ? m with { Zone = Known("z0") } : m);
        Blocked(Plan(skewed, spec), ZoneQuorumUnsafe);
        Blocked(Plan(Cluster(), new() { Placement = new() { PreferredZones = ["a", "b"] } }), ZoneQuorumUnsafe);
    }

    [Theory]
    [InlineData("ShardScaleOut", "Succeeded", "4096-4096")]
    [InlineData("ShardScaleOut", "Failed", "4097-5120")]
    [InlineData("ShardScaleOut", "Succeeded", null)]
    [InlineData("AclSync", "Succeeded", null)]
    public void ScaleOutContinuesAfterSeedRegardlessOfLastOperation(string kind, string phase, string? range)
    {
        var cluster = Cluster(4, allocated: 3);
        var ledger = cluster.SlotsByNativeId.ToDictionary();
        ledger["db-vkc-s0-0"] = [new(0, 4095), new(4097, 5461)];
        ledger["db-vkc-s3-0"] = [new(4096, 4096)];
        var status = new ValkeyClusterStatus
        {
            CurrentShards = 4,
            Operation = new() { Kind = kind, Phase = phase, SlotRanges = range == null ? null : [range] }
        };
        var next = Execute(Plan(cluster with { SlotsByNativeId = ledger }, Spec(4), status: status), "ShardScaleOut");
        Assert.Equal(4095, next.Steps.Cast<ClusterMigrateSlotsStep>().SelectMany(s => s.SlotRanges).Sum(r => r.End - r.Start + 1));
        Assert.IsType<PlanDecision.NoOp>(Plan(Cluster(4), Spec(4), status: status));
    }

    [Theory]
    [InlineData(5461, 5461, 5462)]
    [InlineData(3276, 3277, 3277, 3277, 3277)]
    public void BalancedRemaindersCanBelongToAnyPrimary(params int[] counts)
    {
        var cluster = Cluster(counts.Length);
        var ledger = cluster.SlotsByNativeId.ToDictionary();
        int start = 0;
        for (int i = 0; i < counts.Length; i++)
        {
            ledger[cluster.Shards[i].Members[0].Name] = [new(start, start + counts[i] - 1)];
            start += counts[i];
        }
        var status = new ValkeyClusterStatus
        {
            CurrentShards = counts.Length,
            Operation = new() { Kind = "ShardScaleOut", Phase = "Succeeded", SlotRanges = ["0-0"] }
        };
        Assert.IsType<PlanDecision.NoOp>(Plan(cluster with { SlotsByNativeId = ledger }, Spec(counts.Length), status: status));
    }

    [Fact]
    public void SlotsOwnedByAStaleNodeDoNotTriggerScaleOut()
    {
        var cluster = Cluster();
        var ledger = cluster.SlotsByNativeId.ToDictionary();
        ledger["db-vkc-s0-0"] = [new(3, 5461)];
        ledger["stale"] = [new(0, 2)];
        var snapshot = cluster with { SlotsByNativeId = ledger, StaleClusterNodeIds = new HashSet<string> { "stale" } };
        Assert.Contains("Stale ID", Blocked(Plan(snapshot), AmbiguousTopology).Reason);
    }

    [Fact]
    public void ScaleOutFromThreeToFiveConvergesOneBatchAtATime()
    {
        var cluster = Cluster(5, allocated: 3);
        var spec = new ValkeyClusterSpec { Shards = 5 };
        var status = new ValkeyClusterStatus { CurrentShards = 3 };
        var ledger = cluster.SlotsByNativeId.ToDictionary();
        PlanDecision Next() => Plan(cluster with { SlotsByNativeId = ledger }, spec, status: status);

        // Only the first batch is dispatched before the next observation.
        int remaining = 3277 + 3276;
        var decision = Next();
        while (decision is PlanDecision.Execute)
        {
            var move = Assert.IsType<ClusterMigrateSlotsStep>(Execute(decision, "ShardScaleOut").Steps[0]);
            int size = move.SlotRanges.Sum(r => r.End - r.Start + 1);
            Assert.InRange(size, 1, remaining);
            remaining -= size;
            var source = ledger[move.ExpectedSourceNativeId].ToList();
            foreach (var range in move.SlotRanges)
            {
                var owned = Assert.Single(source, r => r.Start <= range.Start && range.End <= r.End);
                source.Remove(owned);
                if (owned.Start < range.Start) source.Add(new(owned.Start, range.Start - 1));
                if (range.End < owned.End) source.Add(new(range.End + 1, owned.End));
            }
            ledger[move.ExpectedSourceNativeId] = source;
            ledger[move.ExpectedTargetNativeId] =
                [.. ledger.GetValueOrDefault(move.ExpectedTargetNativeId, []), .. move.SlotRanges];
            status.CurrentShards = ledger.Count;
            status.Operation = new()
            {
                Kind = "ShardScaleOut",
                Phase = "Succeeded",
                SlotRanges = move.SlotRanges.Select(r => $"{r.Start}-{r.End}").ToList()
            };
            decision = Next();
        }
        Assert.IsType<PlanDecision.NoOp>(decision);
        Assert.Equal(0, remaining);
        Assert.Equal([3277, 3277, 3277, 3277, 3276],
            cluster.Shards.Select(s => ledger[s.Members[0].Name].Sum(r => r.End - r.Start + 1)));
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
        Assert.Equal(5, plan.Steps.Count);
        Assert.Equal([0, 1, 2], Assert.IsType<ProjectInfrastructureStep>(plan.Steps[0]).ActiveShardIds);
        foreach (var (m, pair) in drained.Reverse().Zip(plan.Steps.Skip(1).Chunk(2)))
        {
            var forget = Assert.IsType<ClusterForgetStep>(pair[0]);
            Assert.Equal(m.Name, forget.ForgottenNativeId);
            Assert.Equal(6, forget.SurvivingRecipientMembers.Count);
            var evict = Assert.IsType<EvictMemberPodStep>(pair[1]);
            Assert.Equal(m.PodUid, evict.ExpectedPodUid);
            Assert.Equal(PvcLifecycleTransition.WhenScaled, evict.PvcTransition);
        }
    }

    [Fact]
    public void ReadersStayPinnedAndOnlyRetiringShardReadersAreReplaced()
    {
        var up = new ValkeyClusterSpec { Shards = 5, ReadReplicas = 6 };
        var existing = Cluster(readers: 6);
        var add = Execute(Plan(existing, up), "ShardScaleOut");
        foreach (var reader in existing.Readers)
            Assert.Equal(reader.ShardId, Assert.Single(add.DesiredMembers, m => m.Name == reader.Name).ShardId);

        var down = new ValkeyClusterSpec { ReadReplicas = 5 };
        var snapshot = Cluster(5, readers: 5, allocated: 3);
        var replace = Execute(Plan(snapshot, down), "ShardScaleIn");
        var replacements = replace.Steps.OfType<EnsureMemberStep>().Select(s => s.Member).ToArray();
        Assert.Equal([7, 8], replacements.Select(m => m.MemberId));
        Assert.Equal([0, 1], replacements.Select(m => m.ShardId));
        var joined = snapshot with
        {
            Readers = [.. snapshot.Readers, .. replacements.Select(m => Node(m.ShardId, m.MemberId, MemberTier.Reader))]
        };
        ((HashSet<string>)snapshot.Shards[0].Members[0].Runtime().KnownClusterNodeIds)
            .UnionWith(joined.Readers.Select(m => m.Name));
        var retire = Execute(Plan(joined, down), "ShardScaleIn");
        foreach (var reader in snapshot.Readers.Skip(3))
        {
            Assert.DoesNotContain(retire.DesiredMembers, m => m.Name == reader.Name);
            Assert.Contains(retire.Steps.OfType<ClusterForgetStep>(), s => s.ForgottenNativeId == reader.Name);
            Assert.Contains(retire.Steps.OfType<EvictMemberPodStep>(), s => s.MemberName == reader.Name &&
                s.PvcTransition == PvcLifecycleTransition.WhenScaled);
        }
    }

    [Fact]
    public void ClusterCoreReplicasScaleInBothDirections()
    {
        var snapshot = Cluster();
        var spec = new ValkeyClusterSpec { ReplicasPerShard = 2 };
        var extra = Execute(Plan(snapshot, spec), "ConfigSync").Steps.OfType<EnsureMemberStep>().ToArray();
        Assert.Equal([0, 1, 2], extra.Select(s => s.Member.ShardId));
        var joined = snapshot with
        {
            Shards = snapshot.Shards.Select((s, i) => s with
            {
                Members = [.. s.Members, Node(i, extra[i].Member.MemberId)]
            }).ToArray()
        };
        Assert.Equal(3, Execute(Plan(joined), "ConfigSync").Steps.OfType<EvictMemberPodStep>().Count());
    }

    [Fact]
    public void SentinelDataAndVotersGrowAndLowerQuorumBeforeShrinking()
    {
        var spec = new ValkeySentinelSpec { DataReplicas = 3, SentinelReplicas = 5, Quorum = 3 };
        var snapshot = Sentinel();
        var data = Execute(Plan(snapshot, spec), "ConfigSync").Single<EnsureMemberStep>();
        Assert.Equal(MemberRole.Replica, data.Member.Role);
        var expanded = snapshot with { Core = [.. snapshot.Core, Node(null, data.Member.MemberId)] };
        var voters = Execute(Plan(expanded, spec), "ConfigSync").Steps.OfType<EnsureMemberStep>().ToArray();
        Assert.Equal(2, voters.Length);
        var full = expanded with
        {
            Voters = [.. snapshot.Voters.Select(m => m.With(m.Runtime() with
            {
                DynamicConfigDrift = new Dictionary<string, ConfigDriftEntry> { ["quorum"] = new("3", "2") }
            })), .. voters.Select(s => Node(null, s.Member.MemberId, MemberTier.Sentinel))]
        };
        var down = Execute(Plan(full), "ConfigSync");
        Assert.Equal(6, down.Steps.Count);
        Assert.All(down.Steps.Take(3), s =>
            Assert.Equal(KeyValuePair.Create("quorum", "2"), Assert.Single(Assert.IsType<SentinelSetStep>(s).Directives)));
        Assert.All(down.Steps.Skip(3), s => Assert.IsType<EvictMemberPodStep>(s));
    }

    [Fact]
    public void MonotonicShardRemainsTheMigrationTargetAcrossObservations()
    {
        var snapshot = Cluster();
        var primary = Node(7, 0);
        var members = new[] { primary, Node(7, 1) };
        ((HashSet<string>)snapshot.Shards[0].Members[0].Runtime().KnownClusterNodeIds).UnionWith(members.Select(m => m.Name));
        var joined = snapshot with { Shards = [.. snapshot.Shards, new(7, members, Known(primary.Name), [])] };
        var migration = Execute(Plan(joined, Spec(4), status: new() { CurrentShards = 3, NextShardId = 8 }), "ShardScaleOut");
        Assert.All(migration.Steps, s => Assert.Equal(primary.Name, Assert.IsType<ClusterMigrateSlotsStep>(s).TargetPrimaryMember));
        Assert.Equal(8, migration.NextShardId);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task ObserverAndPlannerAttachNewOrRecoveredCoreReplica(int incarnation)
    {
        var fixture = new ObservationFixture(false);
        var target = fixture.Sentinel;
        target.Spec!.DataReplicas = 3;
        target.Status = new() { Phase = "Ready", CurrentPrimary = "cache-vks-data-0" };
        var member = new WorkloadMember(MemberRole.Replica, 6, incarnation);
        var ip = ObservationFixture.Ip(6);
        fixture.Add(member, ip);
        fixture.Nodes[ip] = fixture.Nodes[ip] with { Role = new RoleInfo.Primary(0, []) };
        async Task<PlanDecision> Decide() =>
            SentinelPlanner.Plan("cache", target.Spec, target.Status, await fixture.ObserveSentinel(), Now, new());
        var attach = Execute(await Decide(), "ConfigSync");
        var step = attach.Single<ReplicaOfStep>();
        Assert.Equal("cache-vks-data-6", step.ReplicaMember);
        Assert.Equal(ObservationFixture.Ip(0), step.PrimaryEndpoint!.Host);
        target.Status.Members = [.. attach.DesiredMembers];
        Execute(await Decide(), "ConfigSync").Single<ReplicaOfStep>();
        fixture.Nodes[ip] = fixture.Nodes[ip] with { Role = new RoleInfo.Primary(42, []) };
        Blocked(await Decide(), AmbiguousTopology);
    }
}
