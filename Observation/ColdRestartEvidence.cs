using System.Collections.Immutable;
using System.Net;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

// Bind the externally expected identity to the Pod, independently of MYID.
// PrimaryId is null for an original primary.
public sealed record ColdRestartMember(string Pod, string Id, string? PrimaryId);
public sealed record ColdRestartPod(string Pod, ClusterNodeAddress Address, NodeReadings Readings);
public sealed record ColdRestartNode(ColdRestartMember Member, ClusterNodeAddress Address);
public sealed record ColdRestartOwner(string Id, string ShardId, long ConfigEpoch, IReadOnlyList<SlotRange> Slots);
public sealed record ColdRestartBaseline(IReadOnlyList<ColdRestartNode> Nodes,
    IReadOnlyList<ColdRestartOwner> Owners, long CurrentEpoch);
public sealed record ColdRestartMeet(ColdRestartNode Source, ColdRestartNode Target);

// One complete probe pass. Unknown evidence never produces a command candidate.
// Keep the baseline across passes and verify a pending pair before selecting another.
public sealed class ColdRestartEvidence
{
    private const int SlotCount = ValkeyToolContract.ClusterSlotCount;
    private readonly IReadOnlyDictionary<string, ColdRestartNode> members;
    private readonly HashSet<(string From, string To)> links;
    public ColdRestartMeet? NextMeet { get; }
    public string? PendingReason { get; }
    public bool Converged => PendingReason == null;

    private bool Connected(string a, string b) => links.Contains((a, b)) && links.Contains((b, a));

    public bool Confirms(ColdRestartMeet pair)
    {
        var from = pair.Source.Member.Id;
        var to = pair.Target.Member.Id;
        return from != to && pair.Source.Member.PrimaryId == null &&
            members.GetValueOrDefault(from) == pair.Source && members.GetValueOrDefault(to) == pair.Target &&
            Connected(from, to) && links.Contains((to, to));
    }

    public static Observation<ColdRestartBaseline> Capture(IReadOnlyList<ColdRestartMember> expected,
        IReadOnlyList<ColdRestartPod> pods)
    {
        if (pods.Count != expected.Count || pods.FirstOrDefault()?.Readings.Cluster is not { } view)
            return new Observation<ColdRestartBaseline>.Unknown("Missing core readings");

        // Use one candidate partition. Verify requires every independent NODES
        // and SHARDS reply to prove the complete partition before exporting it.
        List<ColdRestartNode> nodes = [];
        List<ColdRestartOwner> owners = [];
        foreach (var member in expected)
        {
            if (pods.FirstOrDefault(p => p.Pod == member.Pod) is not { } pod)
                return new Observation<ColdRestartBaseline>.Unknown($"Missing {member.Pod}");
            nodes.Add(new(member, pod.Address));
            if (member.PrimaryId != null) continue;
            if (view.Nodes.FirstOrDefault(n => n.Id == member.Id) is not { } node ||
                view.Shards.FirstOrDefault(s => s.Nodes.Any(n => n.Id == member.Id)) is not { } shard)
                return new Observation<ColdRestartBaseline>.Unknown($"Missing owner {member.Pod}");
            owners.Add(new(member.Id, shard.Id, node.Epoch, node.Slots.ToImmutableArray()));
        }
        var baseline = new ColdRestartBaseline(nodes.ToImmutableArray(), owners.ToImmutableArray(), view.Info.CurrentEpoch);
        return Verify(baseline, pods) switch
        {
            Observation<ColdRestartEvidence>.Known { Value.PendingReason: null } => new Observation<ColdRestartBaseline>.Known(baseline),
            Observation<ColdRestartEvidence>.Known k => new Observation<ColdRestartBaseline>.Unknown(k.Value.PendingReason!),
            Observation<ColdRestartEvidence>.Unknown u => new Observation<ColdRestartBaseline>.Unknown(u.Reason),
            _ => new Observation<ColdRestartBaseline>.Unknown("Missing core evidence")
        };
    }

    internal static bool ValidBaseline(ColdRestartBaseline baseline)
    {
        var original = baseline.Nodes;
        var owners = baseline.Owners;
        if (original.Count == 0 ||
            original.Any(n => !ValidAddress(n.Address) || string.IsNullOrWhiteSpace(n.Member.Pod) || !ValidId(n.Member.Id)) ||
            original.DistinctBy(n => n.Member.Id).Count() != original.Count ||
            original.DistinctBy(n => n.Address).Count() != original.Count)
            return false;
        var primaries = original.Where(n => n.Member.PrimaryId == null).Select(n => n.Member.Id).ToHashSet();
        if (owners.Count != primaries.Count || !primaries.SetEquals(owners.Select(o => o.Id)) ||
            original.Any(n => n.Member.PrimaryId is { } id && !primaries.Contains(id)) ||
            owners.DistinctBy(o => o.ShardId).Count() != owners.Count ||
            owners.Any(o => !ValidId(o.ShardId) || o.ConfigEpoch < 0 || o.ConfigEpoch > baseline.CurrentEpoch || o.Slots.Count == 0) ||
            !CompletePartition(owners))
            return false;

        return true;
    }

    public static Observation<ColdRestartEvidence> Verify(ColdRestartBaseline baseline, IReadOnlyList<ColdRestartPod> pods)
    {
        static Observation<ColdRestartEvidence> Reject(string reason) => new Observation<ColdRestartEvidence>.Unknown(reason);

        var original = baseline.Nodes;
        if (!ValidBaseline(baseline) || pods.Count != original.Count ||
            pods.Any(p => string.IsNullOrWhiteSpace(p.Pod) || !ValidAddress(p.Address)) || pods.DistinctBy(p => p.Address).Count() != pods.Count ||
            pods.DistinctBy(p => p.Pod).Count() != pods.Count)
            return Reject("Invalid baseline, slot partition or current Pod identity");

        var byPod = pods.ToDictionary(p => p.Pod);
        var members = new Dictionary<string, ColdRestartNode>();
        foreach (var node in original)
        {
            var member = node.Member;
            if (!byPod.TryGetValue(member.Pod, out var pod) || pod.Readings.NativeId != member.Id)
                return Reject($"{member.Pod}: unexpected MYID");
            members.Add(member.Id, node with { Address = pod.Address });
        }

        var pass = new Verification(baseline, byPod, members);
        foreach (var node in members.Values)
            if (pass.Inspect(node.Member) is { } problem) return Reject($"{node.Member.Pod}: {problem}");
        return new Observation<ColdRestartEvidence>.Known(new(members, pass.Links, pass.Pending));
    }

    // Local to Verify. Only the validated links and current identities survive this pass.
    private sealed class Verification(ColdRestartBaseline baseline, Dictionary<string, ColdRestartPod> byPod,
        Dictionary<string, ColdRestartNode> members)
    {
        private readonly Dictionary<string, ClusterNodeAddress> previous = baseline.Nodes.ToDictionary(n => n.Member.Id, n => n.Address);
        private readonly Dictionary<string, ColdRestartOwner> partition = baseline.Owners.ToDictionary(o => o.Id);
        private readonly Dictionary<string, long> epochs = [];
        private long? currentEpoch;
        internal HashSet<(string From, string To)> Links { get; } = [];
        internal string? Pending { get; private set; }

        internal string? Inspect(ColdRestartMember local)
        {
            var pod = byPod[local.Pod];
            var r = pod.Readings;
            if (r.Hello.Mode != "cluster" || r.Server.Mode != "cluster" ||
                r.Persistence is not { Loading: false, AofEnabled: true, LastSaveStatus: "ok", LastAofWriteStatus: "ok" } ||
                r.Cluster is not { } view || r.Replication is not { } replication ||
                view.Migrations.Any(m => !m.IsTerminal))
                return "missing cluster evidence, unhealthy persistence or active migration";

            var info = view.Info;
            currentEpoch ??= info.CurrentEpoch;
            if (info.CurrentEpoch != currentEpoch || info.CurrentEpoch < baseline.CurrentEpoch ||
                info.State is not ("ok" or "fail") || info.SlotsAssigned != SlotCount ||
                info.SlotsPFail is not { } pfail || info.SlotsFail < 0 || info.SlotsOk < 0 ||
                info.SlotsFail > SlotCount || info.SlotsOk > SlotCount || pfail != SlotCount - info.SlotsOk - info.SlotsFail ||
                info.NodesFail == null || info.NodesPFail == null ||
                info.Size != partition.Count || info.KnownNodes != members.Count || info.ConfigSaveStatus != "ok")
                return $"inconsistent CLUSTER INFO or epoch: epoch={info.CurrentEpoch}/{currentEpoch}/{baseline.CurrentEpoch}, " +
                    $"slots={info.SlotsAssigned}/{info.SlotsOk}/{info.SlotsPFail}/{info.SlotsFail}, size={info.Size}/{partition.Count}, " +
                    $"known={info.KnownNodes}/{members.Count}, config={info.ConfigSaveStatus}";
            if (info.State != "ok" || info.SlotsOk != SlotCount || info.NodesFail != 0 || info.NodesPFail != 0)
                Pending ??= $"{pod.Pod}: cluster health";

            return CheckNodes(local, view) ?? CheckShards(local, view) ?? CheckReplication(local, r.Role, replication);
        }

        private string? CheckNodes(ColdRestartMember local, ClusterReadings view)
        {
            var id = local.Id;
            var info = view.Info;
            HashSet<string> seen = [];
            foreach (var node in view.Nodes)
            {
                if (!members.TryGetValue(node.Id, out var peer) || !seen.Add(node.Id) ||
                    node.Flags.Count(f => f == "myself") != (node.Id == id ? 1 : 0) ||
                    node.Flags.Any(f => f is not ("master" or "primary" or "slave" or "replica" or "myself" or "fail" or "fail?")) ||
                    node.Flags.Count(IsRole) != 1 || node.Flags.Any(IsPrimary) != (peer.Member.PrimaryId == null) ||
                    node.PrimaryId != peer.Member.PrimaryId || node.Transitions.Count != 0 ||
                    node.LinkState is not ("connected" or "disconnected") ||
                    node.NumericAddress is not { } address || address != peer.Address && address != previous[node.Id])
                    return $"unexpected NODES identity, role, transition or address for {node.Id}";

                var owner = partition[node.PrimaryId ?? node.Id];
                if (node.Epoch < owner.ConfigEpoch || node.Epoch > info.CurrentEpoch ||
                    epochs.TryGetValue(owner.Id, out var epoch) && node.Epoch != epoch ||
                    node.Id == id && info.MyEpoch != node.Epoch ||
                    (node.PrimaryId == null ? !node.Slots.SequenceEqual(owner.Slots) : node.Slots.Count != 0))
                    return $"conflicting NODES slots or configEpoch for {node.Id}";
                epochs[owner.Id] = node.Epoch;
                if (address == peer.Address && node.LinkState == "connected")
                    Links.Add((id, node.Id));
                else Pending ??= $"{local.Pod}: stale address or disconnected link to {peer.Member.Pod}";
                if (node.Flags.Any(f => f is "fail" or "fail?")) Pending ??= $"{local.Pod}: failure flags";
            }
            return seen.Count == members.Count ? null : "incomplete NODES";
        }

        private string? CheckShards(ColdRestartMember local, ClusterReadings view)
        {
            HashSet<string> seen = [];
            foreach (var shard in view.Shards)
            {
                if (shard.Nodes.Where(n => IsPrimary(n.Role)).ToArray() is not [var leader] ||
                    !partition.TryGetValue(leader.Id, out var owner) || shard.Id != owner.ShardId ||
                    !shard.Slots.SequenceEqual(owner.Slots))
                    return "conflicting SHARDS ownership";
                foreach (var n in shard.Nodes)
                {
                    if (!members.TryGetValue(n.Id, out var peer) || !seen.Add(n.Id) ||
                        !IsRole(n.Role) || (peer.Member.PrimaryId ?? n.Id) != owner.Id ||
                        n.Health is not ("online" or "fail" or "loading") ||
                        (n.TlsPort ?? n.Port) != peer.Address.Port || !IPAddress.TryParse(n.Ip, out var ip) ||
                        !ip.Equals(peer.Address.Ip) && !ip.Equals(previous[n.Id].Ip) ||
                        n.Endpoint != null && n.Endpoint != n.Ip)
                        return $"unexpected SHARDS member {n.Id}";
                    if (!ip.Equals(peer.Address.Ip)) Links.Remove((local.Id, n.Id));
                    if (!ip.Equals(peer.Address.Ip) || n.Health != "online")
                        Pending ??= $"{local.Pod}: SHARDS not online at current IP";
                }
            }
            return seen.Count == members.Count ? null : "incomplete SHARDS";
        }

        private string? CheckReplication(ColdRestartMember local, RoleInfo reported, ReplicationInfo replication)
        {
            if (!ValidId(replication.ReplicationId) || replication.PrimaryOffset < 0 ||
                replication.ConnectedReplicas != replication.ConnectedReplicaPeers.Count)
                return "invalid replication evidence";

            if (local.PrimaryId is { } primary)
            {
                var endpoint = members[primary].Address.Endpoint;
                if (reported is not RoleInfo.Replica replica || replication.Role is not ("slave" or "replica") ||
                    replication.ConnectedReplicas != 0 || replication.SyncInProgress == null ||
                    replication.PrimaryLinkStatus is not ("up" or "down") ||
                    replica.PrimaryEndpoint != endpoint && replica.PrimaryEndpoint != previous[primary].Endpoint ||
                    replication.PrimaryEndpoint != endpoint && replication.PrimaryEndpoint != previous[primary].Endpoint)
                    return "unexpected replication upstream";
                var upstream = byPod[members[primary].Member.Pod].Readings.Replication;
                if (replica.State != "connected" || replica.PrimaryEndpoint != endpoint ||
                    replication.PrimaryEndpoint != endpoint || replication.PrimaryLinkStatus != "up" ||
                    replication.SyncInProgress != false || upstream == null || replication.ReplicationId != upstream.ReplicationId ||
                    replica.Offset != upstream.PrimaryOffset || replication.ReplicaOffset != upstream.PrimaryOffset)
                    Pending ??= $"{local.Pod}: replication not caught up";
            }
            else
            {
                if (reported is not RoleInfo.Primary role || !IsPrimary(replication.Role) || replication.PrimaryEndpoint != null)
                    return "unexpected primary role";
                var replicas = members.Values.Where(n => n.Member.PrimaryId == local.Id).Select(n => n.Address.Endpoint).ToHashSet();
                if (role.Offset < 0 || role.Replicas.Any(p => !replicas.Contains(p.Endpoint)) ||
                    replication.ConnectedReplicaPeers.Any(p => !replicas.Contains(p.Endpoint)))
                    return "unexpected replication peer or offset";
                if (role.Offset != replication.PrimaryOffset || replication.ConnectedReplicas != replicas.Count ||
                    role.Replicas.Count != replicas.Count || !replicas.SetEquals(role.Replicas.Select(p => p.Endpoint)) ||
                    !replicas.SetEquals(replication.ConnectedReplicaPeers.Select(p => p.Endpoint)) ||
                    role.Replicas.Any(p => p.Offset != role.Offset) ||
                    replication.ConnectedReplicaPeers.Any(p => p.State != "online" || p.Offset != role.Offset))
                    Pending ??= $"{local.Pod}: replica acknowledgements";
            }
            return null;
        }
    }

    private ColdRestartEvidence(Dictionary<string, ColdRestartNode> nodes, HashSet<(string From, string To)> links,
        string? pending)
    {
        members = nodes;
        this.links = links;
        PendingReason = pending;
        if (Converged) return;
        var ordered = nodes.Values.OrderBy(n => n.Member.PrimaryId != null)
            .ThenBy(n => n.Member.Pod, StringComparer.Ordinal).ToArray();

        // Bridge disconnected components once, then let gossip fill in the mesh.
        // A MEET receiver also refreshes its own persisted address. The initiator
        // can still need one incoming MEET even after its peers have learnt its IP.
        var reached = new HashSet<string> { ordered[0].Member.Id };
        Queue<string> queue = new(reached);
        while (queue.TryDequeue(out var from))
            foreach (var node in ordered)
                if (Connected(from, node.Member.Id) && reached.Add(node.Member.Id)) queue.Enqueue(node.Member.Id);

        foreach (var target in ordered)
        {
            var to = target.Member.Id;
            foreach (var source in ordered.Where(n => n.Member.PrimaryId == null && n != target)
                .OrderByDescending(n => n.Member.Id == target.Member.PrimaryId))
            {
                var from = source.Member.Id;
                if (!reached.Contains(from)) continue;
                if (links.Contains((to, to)) && (reached.Contains(to) || links.Contains((from, to)))) continue;
                NextMeet = new(source, target);
                return;
            }
        }
    }

    private static bool IsPrimary(string role) => role is "primary" or "master";
    private static bool IsRole(string role) => IsPrimary(role) || role is "slave" or "replica";
    private static bool ValidId(string id) => ObservationPass.IsClusterId(id) && id.Any(c => c != '0');
    private static bool ValidAddress(ClusterNodeAddress address) =>
        address.Port == ValkeyConfigRenderer.DataPort && address.BusPort == ValkeyConfigRenderer.ClusterBusPort &&
        !address.Ip.Equals(IPAddress.Any) && !address.Ip.Equals(IPAddress.IPv6Any);

    private static bool CompletePartition(IEnumerable<ColdRestartOwner> owners)
    {
        int next = 0;
        foreach (var range in owners.SelectMany(o => o.Slots).OrderBy(r => r.Start))
        {
            if (range.Start != next || range.End < next || range.End >= SlotCount) return false;
            next = range.End + 1;
        }
        return next == SlotCount;
    }
}
