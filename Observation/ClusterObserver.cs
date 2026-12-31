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
        var orphans = new List<ObservedMember>();
        var core = members.Where(m => m.Tier == MemberTier.Core).ToLookup(m => m.ShardId);
        var shards = new List<ObservedClusterShard>();
        var bootstrap = TopologyHealth.Bootstrap(status);
        var prior = bootstrap == BootstrapState.Inactive;
        var ownerIds = new HashSet<string>();
        var recordedPrimaries = status?.Members?.Where(m => m.ObservedRole == "Primary" && m.Tier == "Core")
            .Select(m => m.Name).ToHashSet() ?? [];
        bool OwnsSlots(ObservedMember m) => (m.Live?.NativeId ?? m.RecordedNativeId) is { } id && ledger.Owners.ContainsKey(id);
        var active = TopologyHealth.ActiveShardIds(core.SelectMany(g => g), status?.Members ?? [], spec.Shards, OwnsSlots);
        var (readers, exiting) = ReaderPartition.Select(members, active.Cast<int?>(), spec.ReadersPerShard);
        orphans.AddRange(exiting);
        var byShard = readers.ToLookup(m => m.ShardId);
        orphans.AddRange(core.Where(g => g.Key is not int id || !active.Contains(id)).SelectMany(g => g));
        if (active.Length < spec.Shards) health.Degrade("Awaiting shard provisioning");
        bool ClaimsSlots(ObservedMember m) => OwnsSlots(m) || pass.Evidence.GetValueOrDefault(m.Name)?.Cluster?.Nodes
            .Any(n => n.Id == m.Live?.NativeId && n.Slots.Count > 0) == true;
        int lostPrimaries = 0;
        foreach (int shard in active)
        {
            if (byShard[shard].Count() != spec.ReadersPerShard)
                health.Degrade($"Shard {shard} reader count differs from spec");
            var all = core[shard].ToArray();
            var previous = all.Where(m => recordedPrimaries.Contains(m.Name) ||
                m.RecordedNativeId != null && ledger.Owners.ContainsKey(m.RecordedNativeId)).ToArray();
            var group = TopologyHealth.Select(all, spec.ReplicasPerShard + 1, orphans, OwnsSlots);
            var primaries = all.Where(m => m.Live?.Role == ObservedNodeRole.Primary).ToArray();
            var claimants = primaries.Where(ClaimsSlots).ToArray();
            // A larger restore target can have empty primaries even after bootstrap.
            // Complete coverage proves no slots are missing from these shards.
            var assigned = claimants.Length > 0 || all.Any(OwnsSlots) ||
                prior && ledger.Missing.Count > 0 && (previous.Length > 0 || status?.CurrentShards >= active.Length);
            var candidates = assigned ? claimants.Where(OwnsSlots).ToArray() : primaries;
            Observation<string> primary = new Observation<string>.Unknown("No unique primary");
            IReadOnlyList<SlotRange> slots = ImmutableArray<SlotRange>.Empty;
            if (claimants.Length > 1 || assigned && candidates.Length != 1)
                health.Unknown($"Shard {shard} lacks a unique slot-owning primary");
            else if (candidates is [var member] && member.Live?.NativeId is { } id && group.Contains(member))
            {
                primary = new Observation<string>.Known(member.Name);
                ownerIds.Add(id);
                slots = ledger.Owners.GetValueOrDefault(id, slots);
                if (prior && group.Any(m => m.PodPresence == ObjectPresence.Missing && m.RecordedNativeId != null) &&
                    !ledger.ConfirmsOwnership(pass.Evidence[member.Name]))
                    health.Unknown($"Shard {shard} lacks direct confirmation of slot ownership");
                if (byShard[shard].Any(m => !TopologyHealth.Linked(m.Live, member.PodAddress)))
                    health.Degrade($"Shard {shard} reader is not linked to its primary");
                if (group.Any(m => m.Live?.PrimaryEndpoint is { } upstream && upstream.Host != member.PodAddress))
                    health.Degrade($"Shard {shard} follows a different primary");
            }
            if (group.Length != spec.ReplicasPerShard + 1 || slots.Count == 0)
                health.Degrade($"Shard {shard} incomplete");
            if (assigned && primaries.Length > claimants.Length)
                health.Degrade($"Shard {shard} awaiting replica attachment");
            if (candidates.Length == 0 && TopologyHealth.PermanentLoss(previous)) lostPrimaries++;
            if (assigned && TopologyHealth.PermanentLoss(all)) health.Recover($"Shard {shard} lost all durable copies");
            shards.Add(new(shard, group, primary, slots));
        }

        pass.Inventory.SeparateRetained(orphans);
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
        var expected = members.Count(m => m.Tier == MemberTier.Core);
        if (prior) expected = Math.Max(expected, (status?.CurrentShards ?? spec.Shards) * (spec.ReplicasPerShard + 1));
        var outage = reachable == 0 || reachable * 2 < expected;
        var allocated = ledger.Assigned > 0 || pass.Evidence.Values.Any(v => v.Cluster?.Info.SlotsAssigned > 0);
        var fresh = !prior && !allocated && ledger.Conflicts.Count == 0 && ledger.Migrations.Count == 0 &&
            orphans.Count == 0 && (reachable > 0 || bootstrap == BootstrapState.Started ||
                !members.Any(m => m.Tier == MemberTier.Core && m.PodReady));
        if (outage && !fresh)
            health.Unknown("Insufficient cluster probes");
        if (prior && !allocated) health.Unknown("Previously initialized cluster has no observed slots");
        // Only IDs outside the desired membership are FORGET candidates. A failed
        // peer may still be a desired member whose probe temporarily timed out.
        var desired = shards.SelectMany(s => s.Members).Concat(readers);
        var activeIds = desired.Select(m => m.Live?.NativeId ?? m.RecordedNativeId).ToHashSet(StringComparer.Ordinal);
        var stale = members.SelectMany(m => m.Live?.KnownClusterNodeIds ?? ImmutableHashSet<string>.Empty)
            .Where(id => !activeIds.Contains(id)).ToImmutableSortedSet(StringComparer.Ordinal);
        if (stale.Count > 0) health.Degrade("Stale cluster peers");
        return new(shards.ToImmutableArray(), readers, orphans.ToImmutableArray(), pass.Inventory.Retained.ToImmutableArray(),
            stale, ledger.Assigned, ledger.Missing,
            ledger.Conflicts, ledger.Migrations, ledger.MaxEpoch, ledger.Owners, pass.Artifacts, health.Verdict(fresh), health.Reasons)
        { Readings = pass.Evidence };
    }
}
