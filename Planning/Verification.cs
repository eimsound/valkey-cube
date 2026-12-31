using System.Globalization;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using static ValkeyCube.Planning.PlanDecision;
using static ValkeyCube.Planning.PlanBlockKind;

namespace ValkeyCube.Planning;

internal sealed partial class Planner
{
    private PlanDecision? VerifyDispatched()
    {
        if (checkpoint is not { Phase: ValkeyOperationPhases.Dispatched or ValkeyOperationPhases.Verifying } op)
            return null;
        // Let the matching barrier policy restrict planning to declarative role labels.
        if (op is { Kind: "BackupBarrier", RequestUid: { } uid } && policy.ActiveBackupBarrierUid == uid)
            return null;
        // CRD timestamps are UTC. Never consult the host's local time zone.
        var deadline = op.DeadlineAt is DateTime at ? new DateTimeOffset(at.Ticks, TimeSpan.Zero) : (DateTimeOffset?)null;
        // Quorum can prove a dispatched election even when the old primary
        // needs manual recovery. This acknowledges the election without replay.
        if (health == TopologyHealthVerdict.RecoveryRequired && st != null &&
            op is { Kind: "RollingUpgrade" or "Failback", SourceMember: not null } &&
            policy.DispatchedStep is null or ControlledSentinelFailoverStep && Converged(op)) return null;
        if (health != TopologyHealthVerdict.Unknown &&
            (health != TopologyHealthVerdict.RecoveryRequired || op.Kind == "Recovery" &&
                policy.DispatchedStep is EvictMemberPodStep or EnsureMemberStep or DeleteReplacedPvcStep) &&
            ct?.ConflictingSlots.Count is null or 0)
        {
            // A link proves REPLICAOF, never CONFIG REWRITE. Rebuild the original step
            // from current identities so the digest also fences recovery after restart.
            var target = policy.DispatchedStep is ReplicaOfStep { RewriteConfig: true } pending
                ? pending.ReplicaMember : op.TargetMember;
            if (st != null && target != null && inventory.TryGetValue(target, out var replica) && Ready(replica) &&
                st.AttachmentPrimary is { } leader && TopologyHealth.ReadyPrimary(leader) &&
                TopologyHealth.Linked(replica.Live, leader.PodAddress))
            {
                var attachment = SentinelAttachment(replica, leader);
                // Late observations can prove convergence, but cannot authorize another write.
                if (attachment.StepId == op.CurrentStepId)
                    return deadline > now ? new PersistReplicaConfig(attachment) :
                        new Blocked(VerificationTimedOut, "No time remaining to persist replica configuration. Do not replay");
            }
            if (Converged(op)) return null;
        }

        if (deadline <= now)
            return new Blocked(VerificationTimedOut, "Deadline elapsed without proof of convergence. Do not replay");
        var retry = TimeSpan.FromSeconds(5);
        if (deadline is { } end && end - now < retry) retry = end - now;
        return new Blocked(DispatchedOperationInFlight, "Awaiting proof of the dispatched action", retry);
    }

    private bool Converged(ValkeyOperationRecord op)
    {
        ObservedMember? Get(string? name) => name == null ? null : inventory.GetValueOrDefault(name);
        bool Owns(string name, string native, IReadOnlyList<SlotRange> slots)
        {
            if (ct == null || ct.Migrations.Count != 0 || slots.Count == 0 ||
                Get(name) is not { Live.Role: ObservedNodeRole.Primary } m || m.Live.NativeId != native) return false;
            var owned = Expand(Slots(m)).ToHashSet();
            return Expand(slots).All(owned.Contains);
        }
        bool Promoted(string name, string native, string? previous) =>
            ct != null && Get(name) is { Live.Role: ObservedNodeRole.Primary } m && m.Live.NativeId == native &&
            ct.Shards.Any(s => Known(s.PrimaryMember) == name && s.Slots.Count > 0 &&
                (previous == null || s.Members.Any(x => x.Name == previous))) &&
            (op.ExpectedEpoch == null || Epoch > op.ExpectedEpoch);

        if (policy.DispatchedStep is { } step)
        {
            if (op.CurrentStepId != step.StepId) return false;
            if (step is ProjectInfrastructureStep infrastructure)
                return infrastructure.ReadRole == null || infrastructure.ReadRole == ServiceBuilder.ReadRole(readers) &&
                    artifacts.ServiceSelectorsMatch == true;
            if (step is ProjectFilesStep)
                return !policy.ConfigMapMissing && artifacts.AclSecretResourceVersion != null && artifacts.Issues.Count == 0;
            if (step is EvictMemberPodStep evict)
                return Get(evict.MemberName) is not { } old || old.PodPresence == ObjectPresence.Missing ||
                    old.PodUid != null && old.PodUid != evict.ExpectedPodUid;
            if (step is DeleteReplacedPvcStep delete)
                return !inventory.Values.Concat(ct?.RetainedPvcs ?? st!.RetainedPvcs)
                    .Any(m => m.PvcName == delete.PvcName && m.PvcPresence != ObjectPresence.Missing);
            if (step is EnsureMemberStep ensure)
                return Get(names.Pod(ensure.Member)) is { } created && created.Incarnation == ensure.Member.Incarnation &&
                    created.PodPresence == ObjectPresence.Present && created.PvcBound;
            var demoted = step switch
            {
                ControlledClusterFailoverStep c => c.CurrentPrimaryMember,
                ControlledSentinelFailoverStep s => s.CurrentPrimaryMember,
                _ => null
            };
            if (step.Expectations.Where(e => e.Member != demoted).Any(e => Get(e.Member) is not { Live: { } l } m || m.PodUid != e.PodUid ||
                l.NativeId != e.NativeId || l.RunId != e.RunId)) return false;
            return step switch
            {
                ClusterMigrateSlotsStep s => Owns(s.TargetPrimaryMember, s.ExpectedTargetNativeId, s.SlotRanges),
                ClusterAddSlotsRangeStep s => Owns(s.TargetMember, s.ExpectedTargetNativeId, s.SlotRanges),
                ControlledClusterFailoverStep s => Promoted(s.TargetReplicaMember, s.ExpectedTargetNativeId, s.CurrentPrimaryMember),
                ControlledSentinelFailoverStep s => Known(st?.ConsensusPrimaryMember) is { } winner && winner != s.CurrentPrimaryMember,
                ClusterMeetStep s => Get(s.PeerMember)?.Live?.NativeId is { } id &&
                    Get(s.CoordinatorMember)?.Live?.KnownClusterNodeIds.Contains(id) == true,
                ClusterReplicateStep s => TopologyHealth.Linked(Get(s.ReplicaMember)?.Live, Get(s.PrimaryMember)?.PodAddress),
                ReplicaOfStep { RewriteConfig: false } s => s.PrimaryEndpoint is { Port: ValkeyConfigRenderer.DataPort } endpoint &&
                    TopologyHealth.Linked(Get(s.ReplicaMember)?.Live, endpoint.Host),
                DynamicConfigSetStep s => Get(s.TargetMember)?.Live is { } data &&
                    s.Directives.All(d => !data.DynamicConfigDrift.ContainsKey(d.Key)),
                SentinelSetStep s => Get(s.VoterMember)?.Live is { } voter &&
                    s.Directives.All(d => !voter.DynamicConfigDrift.ContainsKey(d.Key)),
                SentinelResetStep s => Get(s.VoterMember) is { } v && TopologyHealth.HealthyVoter(v) &&
                    !HasGhosts(v, inventory.Values),
                AclLoadStep s => Get(s.TargetMember)?.Live?.AclDrifted == false,
                ClusterForgetStep s => s.SurvivingRecipientMembers.All(name =>
                    Get(name)?.Live?.KnownClusterNodeIds.Contains(s.ForgottenNativeId) == false),
                SyncRoleLabelStep s => Get(names.Pod(s.Member)) is { } pod &&
                    pod.CurrentRoleLabel == s.RoleLabel && pod.Serving == s.Serving,
                _ => false
            };
        }

        // Only infer outcomes recoverable from the bounded CRD after process restart.
        // Recovery records the evicted Pod name. After restart, require actual
        // absence before allowing the new incarnation to be provisioned.
        if (op is { Kind: "Recovery", SourceMember: { } replaced })
            return Get(replaced) is { PodPresence: ObjectPresence.Missing, PodUid: null };
        if (op is { TargetMember: { } target, TargetNativeId: { } native })
        {
            if (op.SlotRanges is { Count: > 0 } ranges)
            {
                var slots = new List<SlotRange>();
                foreach (string range in ranges)
                {
                    var parts = range.Split('-');
                    if (parts.Length != 2 || !int.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out int a) ||
                        !int.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out int b) ||
                        a > b || b >= SlotCount) return false;
                    slots.Add(new(a, b));
                }
                return Owns(target, native, slots);
            }
            if (ct != null && op.Kind is "Failback" or "RollingUpgrade" && op.SourceMember != null) return Promoted(target, native, op.SourceMember);
        }
        return op.Kind is "Failback" or "RollingUpgrade" && op.SourceMember is { } source &&
            Known(st?.ConsensusPrimaryMember) is { } current && current != source;
    }
}
