using ValkeyCube.Observation;
using ValkeyCube.Workloads;

namespace ValkeyCube.Planning;

// Endpoint membership is derived from one observation, independently of
// maintenance, checkpoint verification and changes to desired membership.
internal static class EndpointProjection
{
    internal static IReadOnlyList<SyncRoleLabelStep> Plan(ObservedClusterTopology? cluster,
        ObservedSentinelTopology? sentinel)
    {
        List<SyncRoleLabelStep> changes = [];
        var health = cluster?.Health ?? sentinel!.Health;
        bool established = health is TopologyHealthVerdict.Healthy or TopologyHealthVerdict.Degraded;

        void Project(ObservedMember m, ObservedMember? primary)
        {
            if (m is not { PodPresence: ObjectPresence.Present, PodUid: not null } || m.Tier == MemberTier.Sentinel) return;
            bool serving = established && primary is { Live.Role: ObservedNodeRole.Primary } &&
                TopologyHealth.Ready(primary) && TopologyHealth.Ready(m) &&
                primary.Live.Replication is not { Role: "slave" } &&
                (cluster == null || primary.Live.ClusterState == "ok" && m.Live!.ClusterState == "ok") &&
                (primary == m || TopologyHealth.Linked(m.Live, primary.PodAddress));
            var role = m.Tier == MemberTier.Reader ? MemberRole.Reader :
                primary == m || cluster != null && primary == null && m.CurrentRoleLabel == "primary"
                    ? MemberRole.Primary : MemberRole.Replica;
            var step = new SyncRoleLabelStep(new(role, m.MemberId, m.Incarnation, m.ShardId, m.Live?.NativeId), serving);
            if (m.Serving != serving || m.CurrentRoleLabel != step.RoleLabel)
                changes.Add(step with { Expectations = [Planner.Expect(m)] });
        }

        if (sentinel != null)
        {
            var leader = sentinel.ConsensusPrimaryMember is Observation<string>.Known k
                ? sentinel.Core.SingleOrDefault(m => m.Name == k.Value) : null;
            foreach (var m in sentinel.Core.Concat(sentinel.Readers)) Project(m, leader);
        }
        else
        {
            var owners = cluster!.Shards.ToDictionary(s => s.ShardId, s =>
                s.PrimaryMember is Observation<string>.Known k && s.Slots.Count > 0
                    ? s.Members.SingleOrDefault(m => m.Name == k.Value) : null);
            foreach (var m in cluster.Shards.SelectMany(s => s.Members).Concat(cluster.Readers))
                Project(m, m.ShardId is int id ? owners.GetValueOrDefault(id) : null);
        }
        foreach (var m in cluster?.Orphans ?? sentinel!.Orphans) Project(m, null);
        // Withdraw stale routes and demote the previous primary before advertising its successor.
        return changes.OrderBy(s => s.Serving).ThenBy(s => s.Member.Role == MemberRole.Primary).ToArray();
    }
}
