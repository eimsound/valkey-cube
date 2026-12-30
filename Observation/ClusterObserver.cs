using System.Collections.Immutable;
using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

public sealed class ClusterObserver(IReader reader, IValkeyNodeProbe? probe = null, ObservationOptions? options = null)
{
    public async Task<ObservedClusterTopology> ObserveAsync(ValkeyCluster cluster, CancellationToken ct = default)
    {
        var target = new WorkloadTarget(cluster);
        var spec = target.Cluster!;
        var status = cluster.Status;
        var pass = await ObservationPass.RunAsync(reader, target, status?.Members ?? [], probe, options ?? new(), ct);
        var health = new TopologyHealth();
        var ledger = new SlotLedger(pass.Evidence.Values);
        var members = pass.Inventory.Members;
        var orphans = new List<ObservedMember>(pass.Inventory.Retained);
        var readers = TopologyHealth.Select(members.Where(m => m.Tier == MemberTier.Reader), spec.ReadReplicas, orphans);
        if (readers.Length != spec.ReadReplicas) health.Degrade("Reader count differs from spec");
        var core = members.Where(m => m.Tier == MemberTier.Core).ToLookup(m => m.ShardId);
        orphans.AddRange(members.Where(m => m.Tier == MemberTier.Core && m.ShardId >= spec.Shards));
        var shards = new List<ObservedClusterShard>();
        var prior = TopologyHealth.PriorState(status?.Phase, status?.Members) || status?.CurrentShards > 0 ||
            status?.ReadyShards > 0 || status?.CompletedRestoreUid != null;
        var ownerIds = new HashSet<string>();
        var recordedPrimaries = status?.Members?.Where(m => m.ObservedRole == "Primary" && m.Tier == "Core")
            .Select(m => m.Name).ToHashSet() ?? [];
        int lostPrimaries = 0;
        for (int shard = 0; shard < spec.Shards; shard++)
        {
            var all = core[shard].ToArray();
            var group = TopologyHealth.Select(all, spec.ReplicasPerShard + 1, orphans);
            var primaries = group.Where(m => m.Live?.Role == ObservedNodeRole.Primary).ToArray();
            Observation<string> primary = new Observation<string>.Unknown("No unique primary");
            IReadOnlyList<SlotRange> slots = ImmutableArray<SlotRange>.Empty;
            if (primaries is [var member] && member.Live?.NativeId is { } id)
            {
                primary = new Observation<string>.Known(member.Name);
                ownerIds.Add(id);
                slots = ledger.Owners.GetValueOrDefault(id, slots);
                if (group.Any(m => m.Live?.PrimaryEndpoint is { } upstream && upstream.Host != member.PodAddress))
                    health.Degrade($"Shard {shard} follows a different primary");
            }
            if (group.Length != spec.ReplicasPerShard + 1 || slots.Count == 0)
                health.Degrade($"Shard {shard} incomplete");
            if (all.Count(m => m.Live?.Role == ObservedNodeRole.Primary) > 1 && ledger.Assigned > 0) health.Unknown($"Shard {shard} has multiple primaries");
            var previous = all.Where(m => recordedPrimaries.Contains(m.Name) ||
                m.RecordedNativeId != null && ledger.Owners.ContainsKey(m.RecordedNativeId)).ToArray();
            var assigned = previous.Length > 0 || status?.CurrentShards > shard;
            if (primaries.Length == 0 && TopologyHealth.PermanentLoss(previous)) lostPrimaries++;
            if (assigned && TopologyHealth.PermanentLoss(all)) health.Recover($"Shard {shard} lost all durable copies");
            shards.Add(new(shard, group, primary, slots));
        }

        health.Inspect(pass, target, orphans);
        int votingShards = status?.CurrentShards is > 0 ? status.CurrentShards.Value : spec.Shards;
        if (lostPrimaries > 0 && votingShards - lostPrimaries < votingShards / 2 + 1)
            health.Recover("Permanent loss of primary voting quorum");
        if (ledger.InconsistentViews) health.Unknown("CLUSTER SHARDS and CLUSTER NODES disagree");
        if (ledger.Conflicts.Count > 0) health.Unknown("Conflicting primary slot claims");
        if (ledger.Missing.Count > 0) health.Degrade("Incomplete slot coverage");
        if (ledger.Migrations.Count > 0) health.Degrade("Slot migration active");
        if (ledger.Owners.Keys.Any(id => !ownerIds.Contains(id))) health.Degrade("Slots owned outside confirmed shard primaries");
        if (pass.Evidence.Values.Any(v => v.Cluster?.Info is not { State: "ok", SlotsAssigned: 16384, SlotsOk: 16384, SlotsFail: 0 }))
            health.Degrade("Inconsistent or unhealthy CLUSTER INFO");
        var reachable = members.Count(m => m.Tier == MemberTier.Core && pass.Evidence.GetValueOrDefault(m.Name)?.Cluster != null);
        var expected = Math.Max(members.Count(m => m.Tier == MemberTier.Core), status?.Members?.Count(m => m.Tier == "Core") ?? 0);
        if (prior) expected = Math.Max(expected, (status?.CurrentShards ?? spec.Shards) * (spec.ReplicasPerShard + 1));
        var outage = reachable == 0 || reachable * 2 < expected;
        var allocated = ledger.Assigned > 0 || pass.Evidence.Values.Any(v => v.Cluster?.Info.SlotsAssigned > 0);
        var fresh = !prior && !allocated && ledger.Conflicts.Count == 0 && ledger.Migrations.Count == 0 &&
            orphans.Count == 0 && (!pass.Inventory.HasVolumes || reachable > 0);
        if (outage && (!fresh || members.Any(m => m.PodAddress != null) || status?.Members?.Count > 0))
            health.Unknown("Insufficient cluster probes");
        if (prior && !allocated) health.Unknown("Previously initialized cluster has no observed slots");
        return new(shards.ToImmutableArray(), readers, orphans.ToImmutableArray(), ledger.Assigned, ledger.Missing,
            ledger.Conflicts, ledger.Migrations, ledger.MaxEpoch, ledger.Owners, pass.Artifacts, health.Verdict(fresh), health.Reasons);
    }
}
