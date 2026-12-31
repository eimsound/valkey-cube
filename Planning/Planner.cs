using System.Collections.Immutable;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Workloads;
using static ValkeyCube.Planning.PlanDecision;
using static ValkeyCube.Planning.PlanBlockKind;

namespace ValkeyCube.Planning;

public static class ClusterPlanner
{
    public static PlanDecision Plan(string name, ValkeyClusterSpec spec, ValkeyClusterStatus? status,
        ObservedClusterTopology observed, DateTimeOffset nowUtc, PlanningPolicyContext policy) =>
        new Planner(new(ValkeyTargetKinds.ValkeyCluster, name), spec, status, observed,
            null, null, null, nowUtc, policy).Decide();
}

public static class SentinelPlanner
{
    public static PlanDecision Plan(string name, ValkeySentinelSpec spec, ValkeySentinelStatus? status,
        ObservedSentinelTopology observed, DateTimeOffset nowUtc, PlanningPolicyContext policy) =>
        new Planner(new(ValkeyTargetKinds.ValkeySentinel, name), null, null, null,
            spec, status, observed, nowUtc, policy).Decide();
}

// All working state belongs to one evaluation. Never write back through API or observation references.
internal sealed partial class Planner(WorkloadNaming names, ValkeyClusterSpec? cluster, ValkeyClusterStatus? cs,
    ObservedClusterTopology? ct, ValkeySentinelSpec? sentinel, ValkeySentinelStatus? ss,
    ObservedSentinelTopology? st, DateTimeOffset now, PlanningPolicyContext policy)
{
    private sealed record Desired(string Name, WorkloadMember Member, ObservedMember? Seen);
    private readonly List<Desired> desired = [];
    private readonly List<TransitionStep> steps = [];
    private readonly Dictionary<string, ObservedMember> inventory = (ct != null
        ? ct.Shards.SelectMany(s => s.Members).Concat(ct.Readers).Concat(ct.Orphans)
        : st!.Core.Concat(st.Readers).Concat(st.Voters).Concat(st.Orphans))
        .ToDictionary(m => m.Name, StringComparer.Ordinal);
    private readonly ValkeyPlacementSpec placement = cluster?.Placement ?? sentinel!.Placement;
    private readonly ValkeyOperationRecord? checkpoint = cs?.Operation ?? ss?.Operation;
    private readonly TopologyHealthVerdict health = ct?.Health ?? st!.Health;
    private readonly ObservedArtifacts artifacts = ct?.Artifacts ?? st!.Artifacts;
    private readonly IReadOnlyList<ValkeyMemberRecord> records = cs?.Members ?? ss?.Members ?? [];
    private readonly int replicas = cluster?.ReplicasPerShard ?? sentinel!.DataReplicas;
    private readonly int readers = cluster?.DesiredReaders() ?? sentinel!.ReadReplicas;
    private readonly EndpointProjection endpoints = EndpointProjection.Plan(ct, st, cluster?.DesiredReaders() ?? sentinel!.ReadReplicas);
    private readonly string? restoreName = (cs?.CompletedRestoreUid ?? ss?.CompletedRestoreUid) == null
        ? cluster?.Bootstrap?.RestoreName ?? sentinel?.Bootstrap?.RestoreName : null;
    private int nextShard = cs?.NextShardId ?? 0;
    private int nextMember = cs?.NextMemberId ?? ss?.NextMemberId ?? 0;
    private int[] shards = [];
    private string[] zones = [];
    private readonly BootstrapState priorBootstrap = ct != null ? TopologyHealth.Bootstrap(cs) : TopologyHealth.Bootstrap(ss);
    private bool Bootstrap => restoreName != null ||
        health == TopologyHealthVerdict.Unbootstrapped && priorBootstrap != BootstrapState.Inactive ||
        ct is { AssignedSlotCount: > 0 and < SlotCount } && priorBootstrap == BootstrapState.Started;
    private bool Barrier => policy.ActiveBackupBarrierUid != null ||
        policy.ActiveRestoreBarrierUid is { } uid && (restoreName == null || policy.ColdRestore?.RestoreUid != uid);
    private long? Epoch => (ct?.MaxClusterEpoch as Observation<long>.Known)?.Value;
    private IEnumerable<ObservedMember> Active => desired.Select(d => d.Seen).OfType<ObservedMember>();
    private bool CanRetire => policy.OperatorSecondaryPasswordActive && desired.Count > 0 &&
        desired.All(d => d.Seen is
        {
            PodPresence: ObjectPresence.Present, PodTerminating: false,
            Live.OperatorCredentialUsed: OperatorCredentialUsed.Primary
        });
    private static string? Known(Observation<string>? value) => (value as Observation<string>.Known)?.Value;
    private static bool Ready(ObservedMember m) => TopologyHealth.Ready(m);
    private static Blocked Wait(string reason) => new(AwaitingPodReadiness, reason, TimeSpan.FromSeconds(5));
    private static Blocked Ambiguous(string reason) => new(AmbiguousTopology, reason);
    private static Blocked Held() => new(ActiveBarrier, "Backup or restore owns the topology barrier");
    private static string? Native(ObservedMember m) => m.Live?.NativeId ?? m.RecordedNativeId;
    internal static MemberExpectation Expect(ObservedMember m) =>
        new(m.Name, Native(m), m.Live?.RunId, m.PodUid, m.PodIp?.ToString(), m.PvcUid);
    private void Add(TransitionStep step, params IEnumerable<ObservedMember> members) =>
        steps.Add(step with { Expectations = members.Select(Expect).ToImmutableArray() });

    private Execute Emit(string kind)
    {
        ValkeyMemberRecord Record(Desired d)
        {
            var m = d.Seen;
            return new()
            {
                Name = d.Name,
                Tier = d.Member.Tier.ToString(),
                ShardId = d.Member.ShardId,
                MemberId = d.Member.MemberId,
                Incarnation = d.Member.Incarnation,
                PvcName = names.Pvc(d.Member),
                PvcUid = m?.PvcUid ?? m?.RecordedPvcUid,
                PodUid = m?.PodUid,
                NativeId = d.Member.ExpectedNativeId,
                RunId = m?.Live?.RunId,
                ObservedRole = st != null && d.Member.Role is MemberRole.Replica or MemberRole.Reader &&
                    m?.Live?.Role == ObservedNodeRole.Primary && TopologyHealth.UnattachedReplica(m, ss, Primary(null))
                    ? records.FirstOrDefault(r => r.Name == m.Name)?.ObservedRole : m?.Live?.Role.ToString(),
                Zone = Known(m?.Zone),
                Ready = m?.PodReady
            };
        }
        return new(new(kind, steps, desired.Select(Record), nextShard, nextMember, CanRetire));
    }

    internal PlanDecision Decide()
    {
        if (VerifyDispatched() is { } waiting) return waiting;
        var maintenance = cluster?.Maintenance ?? sentinel!.Maintenance;
        if (maintenance.Paused) return new Paused(maintenance.Reason ?? "Maintenance paused");
        if (health == TopologyHealthVerdict.Unknown || ct?.ConflictingSlots.Count > 0 ||
            inventory.Values.Any(m => m.PodPresence == ObjectPresence.Conflicting || m.PvcPresence == ObjectPresence.Conflicting))
        {
            var reasons = ct?.Reasons ?? st!.Reasons;
            var detail = st?.ConsensusPrimaryMember is Observation<string>.Unknown unknown
                ? unknown.Reason : string.Join(", ", reasons.Take(5));
            return Ambiguous(detail.Length > 0 ? detail : "Topology or member identity is uncertain");
        }
        if (st != null && !Bootstrap && PlanSentinelRecovery() is { } conflictDecision)
            return conflictDecision;
        if (health == TopologyHealthVerdict.RecoveryRequired)
            return Recover();
        if ((cluster?.Tls ?? sentinel!.Tls).Enabled &&
            inventory.Values.Any(m => m.PodReady && m.Live?.TlsRotationStatus == TlsRotationStatus.Unknown))
            return Ambiguous("Cannot verify certificate rotation on a Ready member");
        if (ct?.Migrations.Count > 0)
            return new Blocked(DispatchedOperationInFlight, "Waiting for active slot migration", TimeSpan.FromSeconds(5));
        if (restoreName != null)
        {
            if (policy.ColdRestore is not { } input || input.RestoreName != restoreName ||
                string.IsNullOrWhiteSpace(input.ManifestSha256) || string.IsNullOrWhiteSpace(input.IsolatedS3Prefix) ||
                string.IsNullOrWhiteSpace(input.S3.Bucket))
                return new Blocked(AwaitingBootstrapRestore, "Awaiting verified restore artifacts");
            if (!input.Manifest.HasCompleteCoverage() || input.Manifest.SourceTopology != names.BackupTopology ||
                input.Manifest.ExpectedShardCount > (cluster?.Shards ?? 1))
                return new Blocked(AwaitingBootstrapRestore, "Invalid or incompatible backup shard coverage");
        }
        if (BuildMembership() is { } blocked) return blocked;
        if (Barrier)
        {
            steps.AddRange(endpoints.Changes);
            if (steps.Count > 0) return Emit("ConfigSync");
            return Held();
        }
        if (ct != null && placement.StrictZoneQuorum && zones.Length > 0 &&
            !ShardAutoscalingPlanner.ZoneSafe(shards.Length, zones.Length))
            return new Blocked(ZoneQuorumUnsafe, $"Losing a zone leaves no majority at {shards.Length} primaries");

        var surplus = inventory.Values.ExceptBy(desired.Select(d => d.Name), m => m.Name)
            // A stale record for an already absent Reader has no Pod to evict.
            .Where(m => m.Tier != MemberTier.Reader || m.PodPresence != ObjectPresence.Missing)
            .OrderBy(m => m.Live?.Role == ObservedNodeRole.Primary).ThenByDescending(m => m.MemberId)
            .ThenBy(m => m.Name, StringComparer.Ordinal).ToArray();
        var shrinking = ct != null && surplus.Any(m => m.Tier == MemberTier.Core && !shards.Contains(m.ShardId!.Value));
        var growing = ct != null && !Bootstrap && (cs?.CurrentShards < shards.Length ||
            checkpoint is { Kind: "ShardScaleOut", Phase: "Preparing" or "Dispatched" or "Verifying" } ||
            desired.Any(d => d.Member.Role == MemberRole.Primary && (d.Seen == null || Slots(d.Seen).Count == 0)) ||
            !shrinking && ct.AssignedSlotCount == SlotCount && shards.Length >= 2 && HasSlotSkew());
        var kind = restoreName != null ? "Restore" : Bootstrap ? "Bootstrap" :
            shrinking ? "ShardScaleIn" : growing ? "ShardScaleOut" :
            (cs?.CurrentReaders ?? ss?.ReadReplicas) < readers || desired.Count(d => d.Member.Tier == MemberTier.Reader && d.Seen != null) < readers ||
            surplus.Any(m => m.Tier == MemberTier.Reader) ? "ReaderScale" : "ConfigSync";

        if (checkpoint is { Kind: "RollingUpgrade", Phase: "Preparing" or "Dispatched" or "Verifying" } &&
            kind == "ConfigSync") kind = "RollingUpgrade";
        if (Provision(kind) is { } provisioning) return provisioning;

        // Complete the selector handoff in a separate pass, even if another
        // member is still coming up or an exiting reader cannot be probed.
        bool retiringReaders = readers == 0 && surplus.Any(m => m.Tier == MemberTier.Reader);
        var selectors = artifacts.ServiceSelectors;
        var route = endpoints.Read;
        bool repair = selectors?.Match(route.Role) == false;
        if (!Bootstrap && (readers > 0 || retiringReaders && surplus.All(m => m.Tier == MemberTier.Reader)) && repair)
        {
            ProjectInfrastructure();
            return Emit(kind);
        }
        if (Active.Any(m => !Ready(m) || (ct != null || m.Tier == MemberTier.Sentinel) && m.Live?.NativeId == null))
            return Wait("Waiting for Ready members with numeric addresses and runtime identities");
        if (desired.Any(d => d.Member.Role == MemberRole.Primary && d.Seen!.Live!.Role != ObservedNodeRole.Primary))
            return Ambiguous("Observed primary does not match the selected member");

        if (ct != null)
        {
            if (placement.StrictZoneQuorum && (Bootstrap || growing || shrinking))
            {
                var actual = shards.Select(id => Known(Primary(id).Zone)).ToArray();
                if (actual.Contains(null)) return Wait("Waiting for primary zone evidence");
                int largest = actual.GroupBy(z => z).Max(g => g.Count());
                if (shards.Length - largest < shards.Length / 2 + 1)
                    return new Blocked(ZoneQuorumUnsafe, "Observed target primaries cannot survive a single zone loss");
            }
            if (!Bootstrap && ct.AssignedSlotCount != SlotCount)
                return Ambiguous("Incomplete slot coverage outside bootstrap");
            Meet();
            if (Bootstrap && AssignMissingSlots() is { } error) return error;
        }
        if (AttachReplicas() is { } conflict) return conflict;
        if (steps.Count > 0)
        {
            // Set cluster placement roles only. Wait for fresh replication
            // evidence before authorizing traffic on any member.
            if (Bootstrap && ct != null)
                foreach (var d in desired.Where(d => d.Member.Tier == MemberTier.Core))
                    Add(new SyncRoleLabelStep(d.Member), d.Seen!);
            return Emit(kind);
        }
        // Check voter health on the first consensus pass without overriding
        // the elected primary during membership selection.
        if (Bootstrap || st != null && priorBootstrap == BootstrapState.Started)
        {
            if (ct != null && (ct.AssignedSlotCount != SlotCount || Active.Any(m => m.Live?.ClusterState != "ok")))
                return Wait("Awaiting full slot coverage and healthy cluster state");
            if (st != null && (Known(st.ConsensusPrimaryMember) == null ||
                !Active.Where(m => m.Tier == MemberTier.Sentinel).All(TopologyHealth.HealthyVoter)))
                return Wait("Awaiting primary consensus and healthy Sentinel voters");
            return new NoOp("Bootstrap converged", CanRetire);
        }
        if (ct != null && (growing || shrinking) && Rebalance(shrinking, surplus) is { } scale) return scale;
        if (retiringReaders)
        {
            if (selectors == null || surplus.Any(m => !Ready(m))) return Wait("Verify Service selectors and retiring members");
            if (!route.CoreSelectable || !repair && !route.Available)
                return new Blocked(AwaitingCoreReplicaEndpoint, "Awaiting a published, verified core replica endpoint", TimeSpan.FromSeconds(2));
        }
        if (repair && (retiringReaders || surplus.Length == 0))
        {
            ProjectInfrastructure();
            return Emit(kind);
        }
        if (surplus.Length > 0)
        {
            if (kind == "ShardScaleIn" || repair) ProjectInfrastructure();
            return Decommission(surplus, kind);
        }
        if (ct != null && ct.StaleClusterNodeIds.Count > 0)
        {
            foreach (var id in ct.StaleClusterNodeIds.Order(StringComparer.Ordinal))
            {
                if (Active.Any(m => Native(m) == id)) continue;
                if (ct.SlotsByNativeId.ContainsKey(id)) return Ambiguous("Stale ID may still own slots");
                Forget(id);
            }
            if (steps.Count > 0) return Emit("ConfigSync");
        }
        if (Drift() is { } drift) return drift;
        if (readers > 0 && route.Role != MemberRole.Reader)
            return new Blocked(AwaitingReaderEndpoint, "Awaiting a verified, selectable reader", TimeSpan.FromSeconds(2));
        return Failback() ?? CleanupSentinel() ?? new NoOp("Desired topology converged", CanRetire);
    }

    private bool HasSlotSkew()
    {
        // A checkpoint covers only one batch. Any primary can hold a remainder slot.
        var counts = desired.Where(d => d.Member.Role == MemberRole.Primary)
            .Select(d => Slots(d.Seen!).Sum(r => r.End - r.Start + 1)).ToArray();
        return counts.Sum() == SlotCount && counts.Max() - counts.Min() > 1;
    }

    private PlanDecision Recover(ObservedMember? conflict = null)
    {
        if (policy.Recovery is not { } r || !inventory.TryGetValue(r.Member, out var old) ||
            old.Incarnation != r.ExpectedIncarnation || (old.PvcUid ?? old.RecordedPvcUid) != r.ExpectedPvcUid ||
            old.PodUid == null && old.PodPresence != ObjectPresence.Missing || old.PodTerminating ||
            st != null && (conflict != null ? old != conflict : old.GuardFailure == null))
            return new Blocked(RecoveryRequired, "Explicit volume replacement with matching identities required");
        if (Barrier) return Held();
        if (BuildMembership() is { } blocked) return blocked;
        int index = desired.FindIndex(d => d.Name == old.Name);
        if (index < 0) return new Blocked(RecoveryRequired, "Replacement is outside desired membership");
        var replacement = desired[index].Member with { Incarnation = checked(old.Incarnation + 1), ExpectedNativeId = null };
        desired[index] = new(old.Name, replacement, null);
        if (old.PodUid != null) Evict(old, PvcLifecycleTransition.WhenReplaced);
        else
        {
            var storage = cluster?.Storage ?? (old.Tier == MemberTier.Sentinel ? sentinel?.SentinelStorage : null) ?? sentinel!.Storage;
            if (old.PvcPresence == ObjectPresence.Present && storage.RetentionPolicy.WhenReplaced == ValkeyRetentionPolicies.Delete)
                Add(new DeleteReplacedPvcStep(old.PvcName, r.ExpectedPvcUid), old);
        }
        Add(new EnsureMemberStep(replacement));
        return Emit("Recovery");
    }

    private void Evict(ObservedMember m, PvcLifecycleTransition? transition) =>
        Add(new EvictMemberPodStep(m.Name, m.PodUid!, m.PvcName, m.PvcUid ?? m.RecordedPvcUid, transition), m);

    private void Forget(string id) =>
        Add(new ClusterForgetStep(id, Active.Select(m => m.Name).ToImmutableArray()), Active);

    private PlanDecision Decommission(ObservedMember[] surplus, string kind)
    {
        if (surplus.Any(m => m.Tier == MemberTier.Sentinel))
        {
            foreach (var voter in Active.Where(m => m.Tier == MemberTier.Sentinel))
                if (voter.Live!.DynamicConfigDrift.TryGetValue("quorum", out var quorum))
                    Add(new SentinelSetStep(voter.Name, voter.Live.NativeId!, sentinel!.PrimaryName,
                        [KeyValuePair.Create("quorum", quorum.Desired)]), voter);
        }
        foreach (var m in surplus)
        {
            if (!Ready(m) || ct != null && m.Live!.NativeId == null) return Wait("Verify retiring member identities");
            if (m.Live!.Role == ObservedNodeRole.Primary)
            {
                if (st != null && TopologyHealth.UnattachedReplica(m, ss, Primary(null)))
                {
                    // A concurrent scale reversal can retire a Pod before its
                    // first attachment. Confirm demotion before eviction.
                    steps.Add(SentinelAttachment(m, Primary(null)));
                    return Emit(kind);
                }
                if (ct == null || m.ShardId is not int shard || shards.Contains(shard) || Slots(m).Count > 0)
                    return Ambiguous("Cannot decommission an active primary");
            }
            if (m.Tier == MemberTier.Sentinel && Active.Count(x => x.Tier == MemberTier.Sentinel && TopologyHealth.HealthyVoter(x)) < sentinel!.Quorum)
                return Wait("Decommission would lose voter quorum");
            // A Reader blocked by a PDB must stay a known peer. The stale-ID pass
            // forgets it only after observing that the evicted Pod is gone.
            if (m.Tier != MemberTier.Reader && ct != null && Active.Any(a => a.Live!.KnownClusterNodeIds.Contains(m.Live.NativeId!)))
                Forget(m.Live.NativeId!);
            Evict(m, PvcLifecycleTransition.WhenScaled);
        }
        return Emit(kind);
    }
}
