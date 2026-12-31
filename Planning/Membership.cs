using System.Collections.Immutable;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using ValkeyCube.Workloads.Jobs;
using static ValkeyCube.Planning.PlanDecision;

namespace ValkeyCube.Planning;

internal sealed partial class Planner
{
    private Blocked? BuildMembership()
    {
        var all = inventory.Values.OrderBy(m => m.MemberId).ThenBy(m => m.Name, StringComparer.Ordinal).ToArray();
        var core = all.Where(m => m.Tier == MemberTier.Core).ToArray();
        var retained = ct?.RetainedPvcs ?? st!.RetainedPvcs;
        nextMember = Math.Max(nextMember, all.Concat(retained).Select(m => m.MemberId + 1)
            .Concat(records.Select(m => m.MemberId + 1 ?? 0)).DefaultIfEmpty().Max());
        // Soft scheduling preferences don't exclude other observed failure domains.
        zones = (placement.StrictZoneQuorum && placement.PreferredZones is { Count: > 0 } preferred ? preferred :
            core.Select(m => Known(m.Zone)).OfType<string>()).Distinct().Order(StringComparer.Ordinal).ToArray();
        if (cluster != null)
        {
            var ids = TopologyHealth.ActiveShardIds(core, records, cluster.Shards, m => Slots(m).Count > 0).ToList();
            nextShard = Math.Max(nextShard, all.Concat(retained).Select(m => m.ShardId + 1 ?? 0)
                .Concat(ids.Select(i => i + 1)).DefaultIfEmpty().Max());
            while (ids.Count < cluster.Shards) ids.Add(nextShard++);
            shards = ids.ToArray();
        }

        var groups = new List<(int? Shard, bool Fresh, ObservedMember[] Members, ObservedMember[] Candidates)>();
        foreach (int? shard in ct == null ? [null] : shards.Cast<int?>())
        {
            var group = core.Where(m => m.ShardId == shard).ToArray();
            var view = ct?.Shards.SingleOrDefault(s => s.ShardId == shard);
            var elected = Known(view?.PrimaryMember ?? st?.ConsensusPrimaryMember);
            var owners = ct == null ? [] : group.Where(m => Slots(m).Count > 0).ToArray();
            if (owners.Length > 1 || owners.Length == 1 && elected != null && elected != owners[0].Name)
                return Ambiguous("Multiple primary claims for one shard");
            elected ??= owners.SingleOrDefault()?.Name;
            bool fresh = Bootstrap || ct != null && owners.Length == 0 && view?.Slots.Count is null or 0 &&
                (ct.AssignedSlotCount == SlotCount || cs?.CurrentShards == null || cs.CurrentShards < shards.Length);
            if (!fresh && elected == null) return Ambiguous("No confirmed primary");
            // Only the canonical core Pod received a restored artifact. Never choose an empty peer
            // by zone preference or arrival order while waiting for that Pod.
            if (fresh && (restoreName != null || st != null) && group.Length > 0)
            {
                var canonical = group.FirstOrDefault(m => m.MemberId == 0);
                if (canonical == null) return Wait("Awaiting canonical bootstrap primary");
                if (elected != null && elected != canonical.Name)
                    return owners.Length > 0 ? Ambiguous("Restored slots held by a noncanonical primary") :
                        Wait("Awaiting canonical bootstrap primary");
                elected = canonical.Name;
            }
            var candidates = group.Where(m => elected != null
                ? m.Name == elected : m.Live?.Role == ObservedNodeRole.Primary).ToArray();
            if (elected != null && candidates.Length == 0) return Ambiguous("Primary outside core inventory");
            groups.Add((shard, fresh, group, candidates));
        }

        // Count fixed owners and single-domain shards before assigning flexible, slotless shards.
        // Keep membership and ID allocation in shard order regardless of the selection order.
        var counts = zones.ToDictionary(z => z, _ => 0);
        var primaries = new HashSet<string>(StringComparer.Ordinal);
        int DomainCount(ObservedMember[] candidates) => candidates.Length <= 1 ? candidates.Length :
            candidates.Select(m => Known(m.Zone)).OfType<string>().Distinct().Count();
        foreach (var group in groups.OrderBy(g => DomainCount(g.Candidates)))
        {
            var primary = group.Candidates.MinBy(m =>
                Known(m.Zone) is { } zone && counts.TryGetValue(zone, out var n) ? n : int.MaxValue);
            if (primary == null) continue;
            primaries.Add(primary.Name);
            if (Known(primary.Zone) is { } z && counts.ContainsKey(z)) counts[z]++;
        }
        foreach (var (shard, fresh, group, _) in groups)
        {
            var selected = group.OrderByDescending(m => primaries.Contains(m.Name))
                .ThenByDescending(m => m.PodPresence == ObjectPresence.Present).Take(replicas + 1).ToList();
            for (int i = 0; i <= replicas; i++)
            {
                var m = selected.ElementAtOrDefault(i);
                var id = m?.MemberId ?? (fresh && selected.All(x => x.MemberId != i) ? i : nextMember++);
                Include(i == 0 ? MemberRole.Primary : MemberRole.Replica, shard, id, m);
            }
        }

        var pool = all.Where(m => m.Tier == MemberTier.Reader &&
            (ct == null || m.ShardId is int shard && shards.Contains(shard))).Take(readers).ToArray();
        var loads = shards.ToDictionary(s => s, _ => 0);
        for (int i = 0; i < readers; i++)
        {
            var m = pool.ElementAtOrDefault(i);
            int? shard = null;
            if (ct != null)
            {
                shard = m?.ShardId ?? shards.MinBy(s => loads[s]);
                loads[shard.Value]++;
            }
            Include(MemberRole.Reader, shard, m?.MemberId ?? nextMember++, m);
        }
        var voters = all.Where(m => m.Tier == MemberTier.Sentinel).ToArray();
        for (int i = 0; i < sentinel?.SentinelReplicas; i++)
        {
            var m = voters.ElementAtOrDefault(i);
            Include(MemberRole.Sentinel, null, m?.MemberId ?? (Bootstrap ? i : nextMember++), m);
        }
        return null;
    }

    private void Include(MemberRole role, int? shard, int id, ObservedMember? m)
    {
        var member = new WorkloadMember(role, id, m?.Incarnation ?? 1, shard, m == null ? null : Native(m));
        var name = m?.Name ?? names.Pod(member);
        var prior = records.SingleOrDefault(r => r.Name == name);
        if (m == null && prior != null)
            member = member with { Incarnation = prior.Incarnation ?? member.Incarnation, ExpectedNativeId = prior.NativeId };
        desired.Add(new(name, member, m));
        nextMember = Math.Max(nextMember, id + 1);
    }

    private ObservedMember Primary(int? shard) =>
        desired.Single(d => d.Member.ShardId == shard && d.Member.Role == MemberRole.Primary).Seen!;

    private void ProjectInfrastructure() =>
        Add(new ProjectInfrastructureStep(shards.ToImmutableArray(), ServiceBuilder.ReadRole(readers)));

    private void ProjectFiles()
    {
        var primary = st == null ? null : desired.Single(d => d.Member.Role == MemberRole.Primary).Seen;
        if (primary?.Live?.Role == ObservedNodeRole.Primary && Ready(primary))
            Add(new ProjectFilesStep(primary.PodIp), primary);
        else Add(new ProjectFilesStep(null));
    }

    private Blocked? CheckRecreation(Desired d)
    {
        if (d.Seen is not { Tier: MemberTier.Core } m) return null;
        // New members can have a status record before their first successful start.
        if (m.RecordedNativeId == null && !records.Any(r => r.Name == m.Name && r.ObservedRole != null)) return null;
        if (string.IsNullOrEmpty(m.RecordedNativeId) || string.IsNullOrEmpty(m.RecordedPvcUid) ||
            m.PvcPresence != ObjectPresence.Present || m.PvcUid != m.RecordedPvcUid ||
            m.PvcName != names.Pvc(d.Member) || m.Name != names.Pod(d.Member) || m.PvcPhase == "Lost")
            return new Blocked(PlanBlockKind.RecoveryRequired, "Cannot confirm original member and volume");
        if (!m.PvcBound) return Wait("Awaiting original volume binding");

        // A recorded role or a gossip claim alone cannot establish promotion.
        var shard = ct!.Shards.SingleOrDefault(s => s.ShardId == m.ShardId);
        var owner = Primary(m.ShardId);
        if (ct.AssignedSlotCount != SlotCount || d.Member.Role != MemberRole.Replica ||
            shard == null || Known(shard.PrimaryMember) != owner.Name || shard.Slots.Count == 0 ||
            owner.Live is not { Role: ObservedNodeRole.Primary, NativeId: not null, ClusterState: "ok" } ||
            !Ready(owner) || owner.Live.NativeId == m.RecordedNativeId)
            return Ambiguous("Awaiting a confirmed slot-owning primary before recreating a member");
        return null;
    }

    private PlanDecision? Provision(string kind)
    {
        var missing = desired.Where(d => d.Seen == null || d.Seen.PodPresence == ObjectPresence.Missing).ToArray();
        if (missing.Length == 0) return null;
        if (missing.Any(d => d.Seen is { RecordedPvcUid: not null, PvcPresence: ObjectPresence.Missing }))
            return new Blocked(PlanBlockKind.RecoveryRequired, "Recorded volume is missing");
        if (ct != null && !Bootstrap)
            foreach (var d in missing)
                if (CheckRecreation(d) is { } blocked) return blocked;
        var data = missing.Where(d => d.Member.Tier != MemberTier.Sentinel).ToArray();
        var primary = st == null ? null : desired.Single(d => d.Member.Role == MemberRole.Primary).Seen;
        bool startVoters = st != null && primary?.Live?.Role == ObservedNodeRole.Primary && Ready(primary);
        if (data.Length == 0 && !startVoters) return Wait("Awaiting Sentinel primary IP and live role");
        ProjectInfrastructure();
        ProjectFiles();
        foreach (var d in data)
        {
            ColdRestorePodOptions? options = null;
            if (restoreName != null && d.Member.Role == MemberRole.Primary)
            {
                var input = policy.ColdRestore!;
                var artifact = input.Manifest.Shards.ElementAtOrDefault(d.Member.ShardId is int id ? Array.IndexOf(shards, id) : 0);
                if (artifact != null)
                    options = new(artifact.ShardId, input.S3, input.IsolatedS3Prefix,
                        (cluster?.Persistence ?? sentinel!.Persistence).AppendOnly, input.ManifestSha256, input.Spool, input.ToolImage);
            }
            Add(new EnsureMemberStep(d.Member, options), d.Seen == null ? [] : [d.Seen]);
        }
        if (startVoters && data.Length == 0)
        {
            if (Active.Where(m => m.Tier != MemberTier.Sentinel).Any(m => !Ready(m)))
                return Wait("Awaiting Sentinel data Pods");
            if (AttachReplicas() is { } conflict) return conflict;
            foreach (var d in missing) Add(new EnsureMemberStep(d.Member));
        }
        return Emit(kind);
    }

    private void Meet()
    {
        var coordinator = Primary(shards[0]);
        foreach (var peer in Active.Where(m => m != coordinator))
            if (!coordinator.Live!.KnownClusterNodeIds.Contains(peer.Live!.NativeId!))
                Add(new ClusterMeetStep(coordinator.Name, coordinator.Live.NativeId, peer.PodIp!,
                    ValkeyConfigRenderer.DataPort, peer.Name), coordinator, peer);
    }

    private static ReplicaOfStep SentinelAttachment(ObservedMember replica, ObservedMember primary) =>
        new(replica.Name, replica.Live!.RunId, new(primary.PodAddress!, ValkeyConfigRenderer.DataPort), RewriteConfig: true)
        { Expectations = [Expect(replica), Expect(primary)] };

    private Blocked? AttachReplicas()
    {
        foreach (var d in desired.Where(d => d.Member.Role is MemberRole.Replica or MemberRole.Reader))
        {
            var replica = d.Seen!;
            var primary = Primary(d.Member.ShardId);
            var upstream = new ValkeyEndpoint(primary.PodIp!.ToString(), ValkeyConfigRenderer.DataPort);
            if (replica.Live!.Role == ObservedNodeRole.Replica && replica.Live.PrimaryEndpoint == upstream) continue;
            if (ct != null && Slots(replica).Count != 0) return Ambiguous("Replica still owns slots");
            if (ct != null && !Bootstrap && replica.Tier == MemberTier.Core &&
                replica.Live.Role == ObservedNodeRole.Primary &&
                replica.Live.ReplicationOffset is not Observation<long>.Known { Value: 0 } &&
                records.Any(r => r.Name == replica.Name && r.ObservedRole == "Primary"))
                return Ambiguous("Waiting for the returning primary to follow the promoted owner");
            if (ct == null)
            {
                if (replica.Live.Role == ObservedNodeRole.Replica)
                {
                    if (replica.Live.Replication is { } history &&
                        primary.Live!.Replication?.ContainsHistoryOf(history) != true)
                        return Ambiguous("Replica history is outside the elected primary's stream");
                }
                else if (!TopologyHealth.UnattachedReplica(replica, ss, primary))
                    return Ambiguous("Cannot prove this data member is safe to attach");
                steps.Add(SentinelAttachment(replica, primary));
            }
            else
                Add(new ClusterReplicateStep(replica.Name, replica.Live.NativeId, primary.Name,
                    primary.Live!.NativeId!), replica, primary);
        }
        return null;
    }
}
