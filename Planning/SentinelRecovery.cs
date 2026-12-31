using ValkeyCube.Observation;
using ValkeyCube.Workloads;
using static ValkeyCube.Planning.PlanDecision;
using static ValkeyCube.Planning.PlanBlockKind;

namespace ValkeyCube.Planning;

internal sealed partial class Planner
{
    private PlanDecision? PlanSentinelRecovery()
    {
        var leader = Known(st!.ConsensusPrimaryMember);
        if (st.Core.SingleOrDefault(m => m.Name == leader) is not { Live.Role: ObservedNodeRole.Primary } primary)
            return health == TopologyHealthVerdict.RecoveryRequired
                ? new Blocked(RecoveryRequired, "Restore Sentinel quorum and verify the surviving primary before replacing a volume")
                : Ambiguous("No confirmed Sentinel primary");

        var conflicts = new List<ObservedMember>();
        foreach (var member in st.Core.Concat(st.Orphans))
        {
            if (member == primary || member.Tier != MemberTier.Core || member.Live?.Role != ObservedNodeRole.Primary) continue;
            var disposition = TopologyHealth.AssessStandalone(member, ss, primary);
            if (disposition == StandaloneDisposition.Inconclusive) return Ambiguous("Competing data primaries");
            if (disposition == StandaloneDisposition.RecoveryRequired) conflicts.Add(member);
        }
        if (conflicts.Count == 0) return null;
        if (conflicts is not [var peer] || !st.Core.Contains(peer))
            return new Blocked(RecoveryRequired, $"Isolate competing primaries and verify data against elected primary {leader} before changing membership");

        var reason = $"{peer.Name} may contain writes missing from elected primary {leader}. Replication history does not prove safe reattachment.";
        if (!TopologyHealth.ReadyPrimary(primary) || !TopologyHealth.ReadyPrimary(peer) ||
            peer.Live!.HasDownstreamReplicas || peer.Live.Replication is not { ConnectedReplicas: 0 } ||
            peer.PvcUid is not { Length: > 0 } uid || peer.RecordedPvcUid != uid ||
            peer.PvcName != WorkloadNaming.Pvc(peer.Name, peer.Incarnation) || peer.Incarnation == int.MaxValue)
            return new Blocked(RecoveryRequired, $"{reason} Verify both Pods, the original PVC identity and absence of downstream replicas before replacement.");

        var nextClaim = WorkloadNaming.Pvc(peer.Name, peer.Incarnation + 1);
        if (st.RetainedPvcs.Any(m => m.PvcName == nextClaim))
            return new Blocked(RecoveryRequired, $"{reason} Preserve and inspect existing replacement claim {nextClaim} before retrying.");

        var request = new VolumeReplacement(peer.Name, peer.Incarnation, uid);
        if (policy.Recovery != request)
            return new Blocked(RecoveryRequired, $"{reason} Preserve and compare both copies. Only if discarding {peer.PvcName} is safe, " +
                $"annotate the ValkeySentinel with {WorkloadLabels.Prefix}replace-member-volume={peer.Name}:{peer.Incarnation}:{uid}");
        return Recover(peer);
    }
}
