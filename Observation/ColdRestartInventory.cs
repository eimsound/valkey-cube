using System.Net;
using System.Security.Cryptography;
using System.Text;
using KubeMachinery.Serialization;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

internal static class ColdRestartInventory
{
    internal static string Fingerprint(ValkeyColdBaseline value) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(KubeJsonSerializer.Serialize(value))));

    private static ClusterNodeAddress Address(IPAddress ip) =>
        new(ip, ValkeyConfigRenderer.DataPort, ValkeyConfigRenderer.ClusterBusPort);

    internal static List<ColdRestartPod> Pods(ObservedClusterTopology topology) =>
        topology.Shards.SelectMany(s => s.Members)
            .Where(m => m.PodIp != null && topology.Readings.ContainsKey(m.Name))
            .Select(m => new ColdRestartPod(m.Name, Address(m.PodIp!), topology.Readings[m.Name])).ToList();

    internal static ValkeyColdBaseline? Freeze(ValkeyCluster root, ObservedClusterTopology topology)
    {
        var spec = root.Spec!;
        if (!spec.Persistence.AppendOnly || topology.Health != TopologyHealthVerdict.Healthy ||
            topology.Shards.Count != spec.Shards || topology.Orphans.Count != 0 ||
            topology.Readers.Count != 0 || spec.ReadersPerShard != 0) return null;
        List<ColdRestartMember> expected = [];
        var nodes = new Dictionary<string, ObservedMember>();
        foreach (var shard in topology.Shards.OrderBy(s => s.ShardId))
        {
            if (shard.Members.Count != spec.ReplicasPerShard + 1 ||
                shard.PrimaryMember is not Observation<string>.Known primary ||
                shard.Members.SingleOrDefault(m => m.Name == primary.Value)?.Live?.NativeId is not { } owner) return null;
            foreach (var m in shard.Members.OrderBy(m => m.MemberId))
            {
                if (m.Live?.NativeId is not { } id || !m.PvcBound || m.PvcUid == null || !m.PodReady ||
                    m.PodTerminating || m.PvcPresence != ObjectPresence.Present ||
                    m.RecordedPvcUid != null && m.RecordedPvcUid != m.PvcUid) return null;
                expected.Add(new(m.Name, id, m.Name == primary.Value ? null : owner));
                nodes.Add(m.Name, m);
            }
        }
        var pods = Pods(topology);
        if (pods.Select(p => p.Readings.Server.Version).Distinct().Count() != 1 ||
            ColdRestartEvidence.Capture(expected, pods) is not Observation<ColdRestartBaseline>.Known captured) return null;
        var baseline = captured.Value;
        var result = new ValkeyColdBaseline
        {
            Generation = root.Metadata.Generation,
            Version = pods[0].Readings.Server.Version.ToString(),
            Persistence = spec.Persistence,
            CurrentEpoch = baseline.CurrentEpoch
        };
        foreach (var n in baseline.Nodes)
        {
            var m = nodes[n.Member.Pod];
            var owner = baseline.Owners.SingleOrDefault(o => o.Id == n.Member.Id);
            result.Nodes.Add(new()
            {
                Pod = m.Name,
                NativeId = n.Member.Id,
                PrimaryId = n.Member.PrimaryId,
                PvcUid = m.PvcUid!,
                Incarnation = m.Incarnation,
                ShardId = m.ShardId!.Value,
                Ip = n.Address.Ip.ToString(),
                NativeShardId = owner?.ShardId,
                ConfigEpoch = owner?.ConfigEpoch,
                Slots = owner?.Slots.SelectMany(range => new[] { range.Start, range.End }).ToList()
            });
        }
        return result;
    }

    internal static ColdRestartBaseline? Validate(ValkeyCluster root, IReadOnlyList<ValkeyMemberRecord> records)
    {
        var spec = root.Spec!;
        if (root.Status?.ColdBaseline is not { } frozen || frozen.Generation != root.Metadata.Generation ||
            !spec.Persistence.AppendOnly || spec.ReadersPerShard != 0 || frozen.Nodes.Count != records.Count ||
            frozen.Nodes.Select(n => n.NativeId).Distinct().Count() != records.Count ||
            frozen.Nodes.Select(n => n.Pod).Distinct().Count() != records.Count ||
            frozen.Nodes.Select(n => n.PvcUid).Distinct().Count() != records.Count ||
            frozen.Nodes.GroupBy(n => n.ShardId).Count() != spec.Shards ||
            KubeJsonSerializer.Serialize(frozen.Persistence) != KubeJsonSerializer.Serialize(spec.Persistence)) return null;
        var target = new WorkloadTarget(root);
        List<ColdRestartNode> nodes = [];
        List<ColdRestartOwner> owners = [];
        foreach (var group in frozen.Nodes.GroupBy(n => n.ShardId))
        {
            var primaries = group.Where(n => n.PrimaryId == null).ToArray();
            if (primaries is not [var primary] || group.Count() != spec.ReplicasPerShard + 1 ||
                primary.NativeShardId == null || primary.ConfigEpoch == null || primary.Slots is not { Count: > 0 } slots ||
                slots.Count % 2 != 0) return null;
            owners.Add(new(primary.NativeId, primary.NativeShardId, primary.ConfigEpoch.Value,
                slots.Chunk(2).Select(s => new SlotRange(s[0], s[1])).ToArray()));
            foreach (var n in group)
            {
                var r = records.FirstOrDefault(m => m.Name == n.Pod);
                if (r?.MemberId == null || r.ShardId != n.ShardId || r.Incarnation != n.Incarnation ||
                    r.NativeId != n.NativeId || r.PvcUid != n.PvcUid || string.IsNullOrEmpty(n.NativeId) ||
                    string.IsNullOrEmpty(n.PvcUid) || n.PrimaryId != null && n.PrimaryId != primary.NativeId ||
                    !IPAddress.TryParse(n.Ip, out var ip)) return null;
                var member = Member(n, r);
                if (target.Names.Pod(member) != n.Pod || target.Names.Pvc(member) != r.PvcName) return null;
                nodes.Add(new(new(n.Pod, n.NativeId, n.PrimaryId), Address(ip)));
            }
        }
        var baseline = new ColdRestartBaseline(nodes, owners, frozen.CurrentEpoch);
        return ColdRestartEvidence.ValidBaseline(baseline) ? baseline : null;
    }

    internal static WorkloadMember Member(ValkeyColdNode node, ValkeyMemberRecord record) =>
        new(node.PrimaryId == null ? MemberRole.Primary : MemberRole.Replica, record.MemberId!.Value,
            node.Incarnation, node.ShardId, node.NativeId);
}
