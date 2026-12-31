using System.Collections.Immutable;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

internal enum StandaloneDisposition { Inconclusive, Attachable, RecoveryRequired }
internal enum BootstrapState { Inactive, Pending, Started }

internal sealed class TopologyHealth
{
    private readonly SortedSet<string> reasons = new(StringComparer.Ordinal);
    private bool recovery;
    private readonly SortedSet<string> uncertainties = new(StringComparer.Ordinal);
    internal IReadOnlyList<string> Reasons => uncertainties.Concat(reasons).ToImmutableArray();

    internal void Recover(string reason) { recovery = true; reasons.Add(reason); }
    internal void Unknown(string reason) => uncertainties.Add(reason);
    internal void Degrade(string reason) => reasons.Add(reason);

    internal TopologyHealthVerdict Verdict(bool fresh)
    {
        if (recovery) return TopologyHealthVerdict.RecoveryRequired;
        if (uncertainties.Count > 0) return TopologyHealthVerdict.Unknown;
        if (fresh) return TopologyHealthVerdict.Unbootstrapped;
        return reasons.Count > 0 ? TopologyHealthVerdict.Degraded : TopologyHealthVerdict.Healthy;
    }

    // A credential error can block the first observation. Keep setup pending
    // without treating that condition as evidence that we started assigning slots.
    internal const string AwaitingInitialObservation = "AwaitingInitialObservation";

    private static BootstrapState Bootstrap(string? phase, List<V1Condition>? conditions, bool requireMarker = false)
    {
        var marker = conditions?.FirstOrDefault(c => c.Type == "Bootstrapping");
        if (marker == null ? requireMarker : marker.Status != "True")
            return BootstrapState.Inactive;
        return phase switch
        {
            null or "Pending" => BootstrapState.Pending,
            "Bootstrapping" => BootstrapState.Started,
            "Degraded" when marker?.Reason == AwaitingInitialObservation => BootstrapState.Pending,
            "Paused" or "Degraded" when marker != null => BootstrapState.Started,
            _ => BootstrapState.Inactive
        };
    }

    internal static BootstrapState Bootstrap(ValkeyClusterStatus? status) =>
        status?.CompletedRestoreUid != null || status?.ReadyShards > 0 ||
        status?.Phase == null && status?.CurrentShards > 0
            ? BootstrapState.Inactive : Bootstrap(status?.Phase, status?.Conditions);

    // Pod readiness can precede the first consensus. Without an explicit
    // marker, keep treating previously ready voters as established.
    internal static BootstrapState Bootstrap(ValkeySentinelStatus? status) =>
        status?.CompletedRestoreUid != null || status?.CurrentPrimary != null
            ? BootstrapState.Inactive : Bootstrap(status?.Phase, status?.Conditions, requireMarker: status?.ReadySentinels > 0);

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

    internal static bool UnattachedReplica(ObservedMember member, ValkeySentinelStatus? status, ObservedMember? primary) =>
        AssessStandalone(member, status, primary) == StandaloneDisposition.Attachable;

    internal static StandaloneDisposition AssessStandalone(ObservedMember member, ValkeySentinelStatus? status,
        ObservedMember? primary)
    {
        if (member == primary || member.Tier == MemberTier.Sentinel || member.Live is not
            {
                Role: ObservedNodeRole.Primary, PrimaryEndpoint: null,
                ReplicationOffset: Observation<long>.Known { Value: >= 0 } offset
            } live) return StandaloneDisposition.Inconclusive;

        // ROLE and INFO are separate reads. Retry an inconsistent observation before
        // recommending a replacement or dispatching an attachment.
        var history = live.Replication;
        if (history != null && (history.Role != "master" || history.PrimaryEndpoint != null ||
            history.PrimaryOffset != offset.Value)) return StandaloneDisposition.Inconclusive;
        if (live.HasDownstreamReplicas || history is { ConnectedReplicas: not 0 })
            return StandaloneDisposition.RecoveryRequired;

        if (offset.Value > 0)
        {
            if (history == null) return StandaloneDisposition.Inconclusive;
            return primary?.Live?.Replication is { Role: "master", PrimaryEndpoint: null } leader &&
                leader.ContainsHistoryOf(history) ? StandaloneDisposition.Attachable : StandaloneDisposition.RecoveryRequired;
        }

        // AOF reload can produce offset zero with a populated keyspace. The
        // wire guard always requires a fresh all-database emptiness check.
        if (live.KeyspaceEmpty == false) return StandaloneDisposition.RecoveryRequired;
        var previous = status?.Members?.FirstOrDefault(r => r.Name == member.Name);
        bool formerPrimary = status?.CurrentPrimary == member.Name || previous?.ObservedRole == "Primary";
        return !formerPrimary || live.KeyspaceEmpty == true && previous?.PvcUid != null &&
            previous.PvcUid == member.PvcUid && primary != null
            ? StandaloneDisposition.Attachable : StandaloneDisposition.Inconclusive;
    }

    internal static bool HealthyVoter(ObservedMember m) => Ready(m) && m.Live is
    {
        NativeId: not null, Vote: { Tilt: false, QuorumAvailable: true } vote
    } && !vote.MasterFlags.Any(f => f is "s_down" or "o_down" or "disconnected" or "failover_in_progress");

    internal static bool Ready(ObservedMember m) => m is
    {
        PodPresence: ObjectPresence.Present, PodReady: true,
        PodTerminating: false, PodUid: not null, PodIp: not null, GuardFailure: null,
        PvcPresence: ObjectPresence.Present, PvcBound: true, Live: not null
    } &&
        m.Live.Persistence is not ({ Loading: true } or { LastSaveStatus: "err" } or { LastAofWriteStatus: "err" });

    internal static bool ReadyPrimary(ObservedMember member) =>
        Ready(member) && member.Live is
        {
            Role: ObservedNodeRole.Primary, PrimaryEndpoint: null,
            Replication: null or { Role: "master", PrimaryEndpoint: null }
        };

    internal static bool Linked(ObservedNodeRuntime? node, string? address) =>
        node is
        {
            Role: ObservedNodeRole.Replica, PrimaryLinkStatus: "up", SyncInProgress: false,
            PrimaryEndpoint: { Port: ValkeyConfigRenderer.DataPort } endpoint
        } && endpoint.Host == address &&
        (node.Replication == null ||
            node.Replication is { Role: "slave", PrimaryLinkStatus: "up", SyncInProgress: false } info &&
            info.PrimaryEndpoint == endpoint);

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
            if (runtime.AppendOnlyDrift is { } aof)
                Degrade($"{name} appendonly is {aof.Actual ?? "unknown"}, expected {aof.Desired}");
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
                 runtime.Replication != null && !Linked(runtime, runtime.PrimaryEndpoint?.Host) ||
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
