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
            {
                var leaders = shard.Nodes.Where(n => n.Role is "master" or "primary").ToArray();
                if (leaders is not [var leader] || !claims[leader.Id].Any(n => n.Slots.SequenceEqual(shard.Slots)))
                    InconsistentViews = true;
            }
            foreach (var node in cluster.Nodes.Where(n => n.Flags.Contains("master") || n.Flags.Contains("primary")))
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

    private static void Append(List<SlotRange> ranges, int slot)
    {
        if (ranges.Count > 0 && ranges[^1].End + 1 == slot) ranges[^1] = new(ranges[^1].Start, slot);
        else ranges.Add(new(slot, slot));
    }
}
