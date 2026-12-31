using System.Collections.Immutable;
using ValkeyCube.Protocol;

namespace ValkeyCube.Observation;

internal sealed class SlotLedger
{
    private const int Count = 16384;
    internal int Assigned { get; }
    internal bool InconsistentViews { get; }
    internal IReadOnlyList<int> Conflicts { get; }
    internal IReadOnlyList<SlotRange> Missing { get; }
    internal IReadOnlyDictionary<string, IReadOnlyList<SlotRange>> Owners { get; }
    internal IReadOnlyList<SlotMigration> Migrations { get; }
    internal Observation<long> MaxEpoch { get; }

    internal SlotLedger(IEnumerable<NodeReadings> readings)
    {
        var views = readings.Where(n => n.Cluster != null).OrderBy(n => n.NativeId, StringComparer.Ordinal).ToArray();
        var owners = new string?[Count];
        var epochs = new long?[Count];
        var ambiguous = new bool[Count];
        var direct = new string?[Count];
        var competing = new bool[Count];
        var failed = new HashSet<string>(StringComparer.Ordinal);
        long? maximum = null;
        foreach (var view in views)
        {
            var cluster = view.Cluster!;
            if (cluster.Info.CurrentEpoch >= 0)
                maximum = maximum.HasValue ? Math.Max(maximum.Value, cluster.Info.CurrentEpoch) : cluster.Info.CurrentEpoch;
            // SHARDS has no config epoch. Cross-check it within each session before
            // combining epoch-bearing NODES reports from different sessions.
            var claims = cluster.Nodes.ToLookup(n => n.Id);
            foreach (var shard in cluster.Shards.Where(s => s.Slots.Count > 0))
                if (!Consistent(shard, claims, failed)) InconsistentViews = true;
            foreach (var node in cluster.Nodes.Where(IsPrimary))
            {
                if (node.Epoch >= 0 && (!maximum.HasValue || node.Epoch > maximum.Value)) maximum = node.Epoch;
                // A newer epoch supersedes stale gossip, but never hide two live self-claims.
                foreach (var range in node.Slots)
                    for (var slot = range.Start; slot <= range.End; slot++)
                    {
                        if (node.Id == view.NativeId && view.Role is RoleInfo.Primary)
                        {
                            direct[slot] ??= node.Id;
                            competing[slot] |= direct[slot] != node.Id;
                        }
                        if (!epochs[slot].HasValue || node.Epoch > epochs[slot])
                        {
                            epochs[slot] = node.Epoch;
                            owners[slot] = node.Id;
                            ambiguous[slot] = false;
                        }
                        else if (node.Epoch == epochs[slot] && owners[slot] != node.Id) ambiguous[slot] = true;
                    }
            }
        }
        if (failed.Count > 0 && views.Any(v => v.NativeId != null && failed.Contains(v.NativeId) ||
            v.Cluster!.Nodes.Any(n => failed.Contains(n.Id) && n.Slots.Count != 0)))
            InconsistentViews = true;
        MaxEpoch = maximum.HasValue ? new Observation<long>.Known(maximum.Value) : new Observation<long>.Unknown("No cluster epoch");
        var missing = new List<SlotRange>();
        var conflicts = new List<int>();
        var ranges = new Dictionary<string, List<SlotRange>>();
        for (int i = 0; i < Count; i++)
        {
            if (ambiguous[i] || competing[i] || direct[i] != null && direct[i] != owners[i]) { conflicts.Add(i); continue; }
            if (owners[i] is not { } owner) { Append(missing, i); continue; }
            if (!ranges.TryGetValue(owner, out var slots)) ranges[owner] = slots = [];
            Append(slots, i);
            Assigned++;
        }
        Missing = missing.ToImmutableArray();
        Conflicts = conflicts.ToImmutableArray();
        Owners = ranges.ToImmutableSortedDictionary(p => p.Key, p => (IReadOnlyList<SlotRange>)p.Value.ToImmutableArray(), StringComparer.Ordinal);
        Migrations = views.SelectMany(v => v.Cluster!.Migrations)
            .Where(m => m.State.ToLowerInvariant() is not ("completed" or "failed" or "canceled" or "cancelled" or "success"))
            .DistinctBy(m => (m.Name, m.Operation, m.SourceNode, m.TargetNode))
            .OrderBy(m => m.Name, StringComparer.Ordinal).ThenBy(m => m.Operation, StringComparer.Ordinal)
            .Select(m => m with { SlotRanges = m.SlotRanges.ToImmutableArray(), Fields = m.Fields.ToImmutableDictionary() })
            .ToImmutableArray();
    }

    private static bool IsPrimary(ClusterNode node) => node.Flags.Contains("master") || node.Flags.Contains("primary");

    private static bool MatchesOwner(ClusterNode node, IReadOnlyList<SlotRange> slots) =>
        IsPrimary(node) && !node.Flags.Any(f => f is "fail" or "fail?") && node.Slots.SequenceEqual(slots);

    internal bool ConfirmsOwnership(NodeReadings view) =>
        view.Cluster is { Info: { State: "ok", SlotsAssigned: Count, SlotsOk: Count, SlotsFail: 0 } } cluster &&
        view.NativeId is { } id && Owners.TryGetValue(id, out var slots) &&
        cluster.Nodes.Where(n => n.Id == id).ToArray() is [var self] && MatchesOwner(self, slots);

    private static bool Consistent(ClusterShard shard, ILookup<string, ClusterNode> claims, HashSet<string> failed)
    {
        // After failover SHARDS can retain the failed master alongside the new one.
        // NODES must independently confirm failure and loss of ownership in this same view.
        var leaders = shard.Nodes.Where(n => n.Role is "master" or "primary").ToArray();
        if (leaders.Where(n => n.Health == "online").ToArray() is not [var leader] ||
            claims[leader.Id].ToArray() is not [var owner] || !MatchesOwner(owner, shard.Slots)) return false;
        foreach (var other in leaders)
        {
            if (other == leader) continue;
            if (other.Health != "fail" || claims[other.Id].ToArray() is not [var old] ||
                !IsPrimary(old) || !old.Flags.Contains("fail") || old.Slots.Count != 0 ||
                old.Transitions.Count != 0 || old.Epoch >= owner.Epoch) return false;
            failed.Add(old.Id);
        }
        return true;
    }

    private static void Append(List<SlotRange> ranges, int slot)
    {
        if (ranges.Count > 0 && ranges[^1].End + 1 == slot) ranges[^1] = new(ranges[^1].Start, slot);
        else ranges.Add(new(slot, slot));
    }
}
