using System.Collections.Immutable;
using k8s.Models;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using static ValkeyCube.Planning.PlanDecision;
using static ValkeyCube.Planning.PlanBlockKind;

namespace ValkeyCube.Planning;

internal sealed partial class Planner
{
    private const int SlotCount = 16384;

    // Retiring and non-contiguously numbered shards may only appear in Orphans and the native ledger.
    private IReadOnlyList<SlotRange> Slots(ObservedMember member)
    {
        if (Native(member) is { } id && ct!.SlotsByNativeId.TryGetValue(id, out var owned)) return owned;
        return ct!.Shards.FirstOrDefault(s => Known(s.PrimaryMember) == member.Name)?.Slots ?? [];
    }

    private static IEnumerable<int> Expand(IEnumerable<SlotRange> ranges) =>
        ranges.SelectMany(r => Enumerable.Range(r.Start, r.End - r.Start + 1));

    private static IEnumerable<SlotRange> Compress(IEnumerable<int> sorted)
    {
        SlotRange? pending = null;
        foreach (int slot in sorted)
        {
            if (pending is { } last && last.End + 1 == slot) pending = last with { End = slot };
            else
            {
                if (pending.HasValue) yield return pending.Value;
                pending = new(slot, slot);
            }
        }
        if (pending.HasValue) yield return pending.Value;
    }

    private static int Share(int total, int count, int index) => total / count + (index < total % count ? 1 : 0);

    private Blocked? AssignMissingSlots()
    {
        var backup = restoreName == null ? null : policy.ColdRestore!.Manifest.Shards;
        var covered = new HashSet<int>();
        foreach (var artifact in backup ?? [])
            foreach (int slot in Expand(artifact.Slots))
                if (!covered.Add(slot)) return Ambiguous("Overlapping restore slot ranges");

        var primaries = shards.Select(s => Primary(s)).ToArray();
        var assigned = primaries.SelectMany(m => Expand(Slots(m))).ToHashSet();
        if (assigned.Count != ct!.AssignedSlotCount) return Ambiguous("Slots outside bootstrap membership");
        var available = Enumerable.Range(0, SlotCount).Where(slot => !covered.Contains(slot)).ToArray();
        var targets = primaries;
        if (backup != null)
        {
            var empty = primaries.Where((_, i) => i >= backup.Count || backup[i].Slots.Count == 0).ToArray();
            if (backup.Count < shards.Length) targets = primaries.Skip(backup.Count).ToArray();
            else if (empty.Length > 0) targets = empty;
        }
        // Partition the original difference, then subtract completed assignments. Retries keep the same boundaries.
        int start = 0;
        for (int i = 0; i < targets.Length; i++)
        {
            int count = Share(available.Length, targets.Length, i);
            var missing = available.Skip(start).Take(count).Where(slot => !assigned.Contains(slot));
            foreach (var batch in Compress(missing).Chunk(32))
                Add(new ClusterAddSlotsRangeStep(targets[i].Name, targets[i].Live!.NativeId!,
                    batch.ToImmutableArray()), targets[i]);
            start += count;
        }
        return null;
    }

    private sealed record Move(ObservedMember Source, ObservedMember Target, int[] Slots);

    private PlanDecision? Rebalance(bool shrinking, ObservedMember[] surplus)
    {
        var surviving = shards.Select(s => Primary(s)).ToArray();
        var retiring = surplus.Where(m => m.Tier == MemberTier.Core && !shards.Contains(m.ShardId!.Value))
            .GroupBy(m => m.ShardId).OrderBy(g => g.Key).ToArray();
        var primaries = new List<ObservedMember>(surviving);
        foreach (var group in retiring)
        {
            if (group.Any(m => !Ready(m)) ||
                group.Where(m => m.Live!.Role == ObservedNodeRole.Primary).ToArray() is not [var owner])
                return Ambiguous("Cannot identify retiring primary");
            primaries.Add(owner);
        }

        var slots = primaries.ToDictionary(m => m.Name, m => Expand(Slots(m)).Order().ToArray());
        if (slots.Values.Sum(s => s.Length) != SlotCount || slots.Values.SelectMany(x => x).Distinct().Count() != SlotCount)
            return Ambiguous("Resharding requires complete, unique slot ownership");
        if (shrinking && primaries.Skip(shards.Length).All(m => slots[m.Name].Length == 0)) return null;
        if (Active.Where(m => m.Tier == MemberTier.Core && m.Live?.Role == ObservedNodeRole.Replica)
            .Any(m => !CaughtUp(m))) return Wait("Core replicas must catch up before migration");

        var donors = new Queue<(ObservedMember Member, int Offset)>();
        var deficits = new List<(ObservedMember Member, int Count)>();
        for (int i = 0; i < primaries.Count; i++)
        {
            var member = primaries[i];
            int target = i >= shards.Length ? 0 : Share(SlotCount, shards.Length, i);
            int have = slots[member.Name].Length;
            if (have > target) donors.Enqueue((member, target));
            if (have < target) deficits.Add((member, target - have));
        }

        var moves = new List<Move>();
        foreach (var (target, count) in deficits)
        {
            int remaining = count;
            while (remaining > 0)
            {
                var (source, offset) = donors.Dequeue();
                var owned = slots[source.Name];
                int n = Math.Min(remaining, owned.Length - offset);
                moves.Add(new(source, target, owned[offset..(offset + n)]));
                if (offset + n < owned.Length) donors.Enqueue((source, offset + n));
                remaining -= n;
            }
        }
        if (moves.Count == 0) return null;
        if (shrinking && !MemorySafe(moves, slots))
            return new Blocked(MemoryCeilingExceeded, "Unknown or insufficient memory/RSS headroom for the complete drain");

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(policy.MaxSlotsPerBatch);
        foreach (var (source, target, values) in moves)
            foreach (var batch in values.Chunk(policy.MaxSlotsPerBatch))
                foreach (var ranges in Compress(batch).Chunk(32))
                    Add(new ClusterMigrateSlotsStep(source.Name, source.Live!.NativeId!, target.Name,
                        target.Live!.NativeId!, ranges.ToImmutableArray(), Epoch), source, target);
        return Emit(shrinking ? "ShardScaleIn" : "ShardScaleOut");
    }

    private bool MemorySafe(List<Move> moves, Dictionary<string, int[]> owned)
    {
        decimal? limit = null;
        if (cluster!.Pod.Resources?.Limits?.GetValueOrDefault("memory") is { } quantity)
        {
            try { limit = new ResourceQuantity(quantity).ToDecimal(); }
            catch (Exception e) when (e is FormatException or OverflowException or ArgumentException) { return false; }
            if (limit <= 0) return false;
        }
        var ceilings = new Dictionary<string, decimal>();
        foreach (var member in moves.SelectMany(m => new[] { m.Source, m.Target }).DistinctBy(m => m.Name))
        {
            if (member.Live?.Memory is not { UsedMemory: >= 0, UsedMemoryRss: >= 0 } memory) return false;
            decimal? ceiling = limit;
            if (memory.MaxMemory is > 0 and var max) ceiling = Math.Min(ceiling ?? max, max);
            if (ceiling == null) return false;
            ceilings[member.Name] = ceiling.Value;
        }
        // Account for all incoming batches together, without credit for any pending outgoing transfers.
        foreach (var group in moves.GroupBy(m => m.Target))
        {
            var memory = group.Key.Live!.Memory!;
            decimal used = memory.UsedMemory, rss = memory.UsedMemoryRss;
            foreach (var move in group)
            {
                decimal fraction = (decimal)move.Slots.Length / owned[move.Source.Name].Length;
                var donor = move.Source.Live!.Memory!;
                used += fraction * donor.UsedMemory;
                rss += fraction * donor.UsedMemoryRss;
            }
            if (Math.Max(used, rss) * 1.10m > ceilings[group.Key.Name] * 0.85m) return false;
        }
        return true;
    }
}
