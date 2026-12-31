using System.Collections.Immutable;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

internal sealed class TopologyHealth
{
    private readonly SortedSet<string> reasons = new(StringComparer.Ordinal);
    private bool recovery;
    private bool uncertain;
    internal IReadOnlyList<string> Reasons => reasons.ToImmutableArray();

    internal void Recover(string reason) { recovery = true; reasons.Add(reason); }
    internal void Unknown(string reason) { uncertain = true; reasons.Add(reason); }
    internal void Degrade(string reason) => reasons.Add(reason);

    internal TopologyHealthVerdict Verdict(bool fresh)
    {
        if (recovery) return TopologyHealthVerdict.RecoveryRequired;
        if (uncertain) return TopologyHealthVerdict.Unknown;
        if (fresh) return TopologyHealthVerdict.Unbootstrapped;
        return reasons.Count > 0 ? TopologyHealthVerdict.Degraded : TopologyHealthVerdict.Healthy;
    }

    // A pause or failure can interrupt first setup. Only carry the marker across
    // those phases, and never let it override evidence of an initialized topology.
    private static bool InitialPhase(string? phase, List<V1Condition>? conditions, bool requireMarker = false)
    {
        var marker = conditions?.FirstOrDefault(c => c.Type == "Bootstrapping");
        return phase switch
        {
            "Paused" or "Degraded" => marker?.Status == "True",
            null or "Pending" or "Bootstrapping" => marker == null ? !requireMarker : marker.Status == "True",
            _ => false
        };
    }

    internal static bool Initial(ValkeyClusterStatus? status) =>
        status?.CompletedRestoreUid == null && status?.ReadyShards is not > 0 &&
        (status?.Phase != null || status?.CurrentShards is not > 0) &&
        InitialPhase(status?.Phase, status?.Conditions);

    // A gap alone is not evidence that we started assigning these slots.
    internal static bool ResumingSlotAssignment(ValkeyClusterStatus? status, ObservedClusterTopology observed) =>
        observed.AssignedSlotCount is > 0 and < 16384 &&
        status?.Phase is "Bootstrapping" or "Paused" or "Degraded" && Initial(status);

    // Pod readiness can precede the first consensus. Without an explicit
    // marker, keep treating previously ready voters as established.
    internal static bool Initial(ValkeySentinelStatus? status) =>
        status?.CompletedRestoreUid == null && status?.CurrentPrimary == null &&
        InitialPhase(status?.Phase, status?.Conditions, requireMarker: status?.ReadySentinels > 0);

    // Shard IDs are monotonic identities, independent of the current number of shards.
    internal static int[] ActiveShardIds(IEnumerable<ObservedMember> core, IReadOnlyList<ValkeyMemberRecord> records,
        int count, Func<ObservedMember, bool> ownsSlots)
    {
        var recorded = records.Where(r => r.Tier == "Core").Select(r => r.ShardId).OfType<int>().ToHashSet();
        var owners = core.Where(ownsSlots).Select(m => m.ShardId).OfType<int>().ToHashSet();
        return core.Select(m => m.ShardId).OfType<int>().Union(recorded)
            .OrderByDescending(owners.Contains).ThenByDescending(recorded.Contains).ThenBy(id => id)
            .Take(count).Order().ToArray();
    }

    internal static bool UnattachedReplica(ObservedMember member, ValkeySentinelStatus? status) =>
        member.Live?.ReplicationOffset is Observation<long>.Known { Value: 0 } &&
        member.Name != status?.CurrentPrimary &&
        status?.Members?.Any(r => r.Name == member.Name && r.ObservedRole == "Primary") != true;

    internal static bool PermanentLoss(IReadOnlyList<ObservedMember> members) => members.Count > 0 &&
        members.All(m => m.Live == null && (m.PvcPhase == "Lost" ||
            m.PvcPresence == ObjectPresence.Missing && m.PodPresence == ObjectPresence.Missing && m.RecordedPvcUid != null));

    internal void Inspect(ObservationPass pass, WorkloadTarget target, IReadOnlyList<ObservedMember> orphans)
    {
        foreach (var issue in pass.Inventory.Conflicts) Unknown(issue);
        foreach (var issue in pass.Artifacts.Issues) Degrade(issue);
        if (orphans.Count > 0) Degrade("Extra members");
        var ids = new HashSet<string>();
        var endpoints = new HashSet<(string, bool)>();
        var policy = target.Placement.Failback;
        bool requireZone = target.Placement.StrictZoneQuorum || target.Placement.PreferredZones is { Count: > 0 };
        foreach (var member in pass.Inventory.Members)
        {
            var name = member.Name;
            if (member.GuardFailure != null) Recover($"{name} blocked by startup guard ({member.GuardFailure})");
            if (member.PodPresence == ObjectPresence.Conflicting || member.PvcPresence == ObjectPresence.Conflicting)
                Unknown($"{name} object identity conflict");
            if (!member.PodReady || member.PodTerminating || !member.PvcBound) Degrade($"{name} Pod or storage unavailable");
            if (requireZone && member.Zone is not Observation<string>.Known) Degrade($"{name} zone unknown");
            if (member.PodTemplateDrifted) Degrade($"{name} Pod template drift");
            if (member.Live is not { } runtime)
            {
                Degrade($"{name} runtime unavailable");
                continue;
            }
            if (runtime.NativeId != null && !ids.Add(runtime.NativeId)) Unknown($"{name} duplicate native ID");
            if (member.RecordedNativeId != null && member.RecordedNativeId != runtime.NativeId)
                Unknown($"{name} native ID differs from status");
            if (member.PodAddress != null && !endpoints.Add((member.PodAddress, member.Tier == MemberTier.Sentinel)))
                Unknown($"{name} duplicate endpoint");
            if (runtime.DynamicConfigDrift.Count > 0) Degrade($"{name} configuration drift");
            if (runtime.AclDrifted) Degrade($"{name} ACL drift");
            if (runtime.OperatorCredentialUsed == OperatorCredentialUsed.Secondary) Degrade($"{name} still requires secondary credential");
            if (runtime.TlsRotationStatus is TlsRotationStatus.Unknown or TlsRotationStatus.PendingReload)
                Degrade($"{name} certificate not converged");
            if (runtime.Persistence is { Loading: true } or { LastAofWriteStatus: "err" } or { LastSaveStatus: "err" })
                Degrade($"{name} persistence unhealthy");
            if ((member.Tier == MemberTier.Sentinel) != (runtime.Role == ObservedNodeRole.Sentinel))
                Unknown($"{name} unexpected server role");
            if (member.Tier == MemberTier.Reader && runtime.Role != ObservedNodeRole.Replica)
                Degrade($"{name} reader is not a replica");
            if (runtime.Role == ObservedNodeRole.Replica &&
                (runtime.PrimaryLinkStatus == "down" || runtime.SyncInProgress == true ||
                 runtime.ReplicationLagBytes is not Observation<long>.Known lag || lag.Value > policy.MaxLagBytes ||
                 runtime.LastPrimaryAckSeconds is Observation<long>.Known age && age.Value > policy.MaxAckAgeSeconds))
                Degrade($"{name} replication unhealthy or lag unknown");
        }
    }

    // Preserve a promoted primary when selecting surplus replicas after a scale-in.
    internal static ImmutableArray<ObservedMember> Select(IEnumerable<ObservedMember> members, int count,
        List<ObservedMember> orphans, Func<ObservedMember, bool>? ownsSlots = null)
    {
        var ordered = members.OrderByDescending(m => m.PodPresence != ObjectPresence.Missing)
            .ThenByDescending(m => ownsSlots?.Invoke(m) ?? (m.Tier == MemberTier.Core && m.Live?.Role == ObservedNodeRole.Primary))
            .ThenBy(m => m.Live?.Role == ObservedNodeRole.Primary)
            .ThenBy(m => m.MemberId).ThenBy(m => m.Name, StringComparer.Ordinal).ToArray();
        orphans.AddRange(ordered.Skip(count));
        return ordered.Take(count).ToImmutableArray();
    }
}
