using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Planning;

internal static class SentinelCleanup
{
    // Use the same live inventory before and after dispatch. A still-present Pod
    // can become surplus during verification and continue to announce itself.
    internal static bool HasGhosts(ObservedMember voter, IEnumerable<ObservedMember> inventory)
    {
        if (voter.Live?.Vote is not { } vote) return false;
        var endpoints = inventory.Where(m => m is { PodPresence: ObjectPresence.Present, PodTerminating: false, PodAddress: not null })
            .Select(m => new ValkeyEndpoint(m.PodAddress!, m.Tier == MemberTier.Sentinel
                ? ValkeyConfigRenderer.SentinelPort : ValkeyConfigRenderer.DataPort)).ToHashSet();
        return vote.Replicas.Concat(vote.OtherSentinels).Any(e => !endpoints.Contains(e));
    }

    internal static bool RequiresAllVoters(ValkeySentinelSpec spec) => spec.Quorum == spec.SentinelReplicas;

    // CKQUORUM can succeed using the very peer about to be reset. Require a
    // surviving quorum whose members can already see one another without it.
    internal static bool CanReset(ObservedMember candidate, IEnumerable<ObservedMember> voters, int quorum)
    {
        var remaining = voters.Where(v => v != candidate && TopologyHealth.HealthyVoter(v)).ToArray();
        if (remaining.Length < quorum) return false;
        foreach (var voter in remaining)
        {
            var vote = voter.Live!.Vote!;
            foreach (var peer in remaining.Where(p => p != voter))
            {
                var endpoint = new ValkeyEndpoint(peer.PodAddress!, ValkeyConfigRenderer.SentinelPort);
                if (!vote.OtherSentinels.Contains(endpoint) || vote.UnavailableSentinels.Contains(endpoint)) return false;
            }
        }
        return true;
    }
}
