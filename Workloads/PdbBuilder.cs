using KubeMachinery.Apply.Builtins.Policy.V1;

namespace ValkeyCube.Workloads;

public static class PdbBuilder
{
    // Pass inventory IDs when the active shards are no longer contiguous.
    public static IEnumerable<PodDisruptionBudgetApplyConfiguration> Build(WorkloadTarget target, IEnumerable<int>? shardIds = null)
    {
        if (target.Cluster is { } cluster)
        {
            foreach (int id in (shardIds ?? Enumerable.Range(0, cluster.Shards)).Distinct().Order())
                yield return Budget(target.Names.ShardPdb(id), MemberTier.Core, Math.Max(1, cluster.ReplicasPerShard), id);
        }
        else
        {
            yield return Budget(target.Names.DataPdb, MemberTier.Core, Math.Max(1, target.Sentinel!.DataReplicas));
            yield return Budget(target.Names.SentinelPdb, MemberTier.Sentinel, target.Sentinel.Quorum);
        }

        PodDisruptionBudgetApplyConfiguration Budget(string name, MemberTier tier, int minimum, int? shardId = null) =>
            PodDisruptionBudgetApplyConfiguration.Create(name, target.Namespace)
                .WithLabels(WorkloadLabels.Common(target)).WithOwnerReferences(target.Owner())
                .WithSpec(new() { MinAvailable = minimum, Selector = new() { MatchLabels = WorkloadLabels.Selector(target, tier, shardId) } });
    }
}
