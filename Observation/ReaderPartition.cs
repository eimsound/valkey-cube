using System.Collections.Immutable;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

// Reader identities stay on their original shard. Sentinel has one unsharded group.
internal sealed record ReaderPartition(ImmutableArray<ObservedMember> Retained, ImmutableArray<ObservedMember> Exiting)
{
    internal static ReaderPartition Select(IEnumerable<ObservedMember> inventory, IEnumerable<int?> shards, int perShard)
    {
        var active = shards.ToHashSet();
        var retained = ImmutableArray.CreateBuilder<ObservedMember>();
        var exiting = ImmutableArray.CreateBuilder<ObservedMember>();
        foreach (var group in inventory.Where(m => m.Tier == MemberTier.Reader).GroupBy(m => m.ShardId).OrderBy(g => g.Key))
        {
            var ordered = group.OrderByDescending(m => m.PodPresence == ObjectPresence.Present && !m.PodTerminating)
                .ThenByDescending(m => m.PodPresence == ObjectPresence.Present)
                .ThenBy(m => m.MemberId).ThenBy(m => m.Name, StringComparer.Ordinal).ToArray();
            int keep = active.Contains(group.Key) ? perShard : 0;
            retained.AddRange(ordered.Take(keep));
            exiting.AddRange(ordered.Skip(keep));
        }
        return new(retained.ToImmutable(), exiting.ToImmutable());
    }
}
