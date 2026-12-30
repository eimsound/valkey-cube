using System.Collections.Immutable;
using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

public sealed class SentinelObserver(IReader reader, IValkeyNodeProbe? probe = null, ObservationOptions? options = null)
{
    public async Task<ObservedSentinelTopology> ObserveAsync(ValkeySentinel sentinel, CancellationToken ct = default)
    {
        var target = new WorkloadTarget(sentinel);
        var spec = target.Sentinel!;
        var status = sentinel.Status;
        var pass = await ObservationPass.RunAsync(reader, target, status?.Members ?? [], probe, options ?? new(), ct);
        var health = new TopologyHealth();
        var members = pass.Inventory.Members;
        var orphans = new List<ObservedMember>();
        var core = TopologyHealth.Select(members.Where(m => m.Tier == MemberTier.Core), spec.DataReplicas + 1, orphans);
        var readers = TopologyHealth.Select(members.Where(m => m.Tier == MemberTier.Reader), spec.ReadReplicas, orphans);
        var voters = TopologyHealth.Select(members.Where(m => m.Tier == MemberTier.Sentinel), spec.SentinelReplicas, orphans);
        pass.Inventory.SeparateRetained(orphans);
        health.Inspect(pass, target, orphans);
        if (core.Length != spec.DataReplicas + 1 || readers.Length != spec.ReadReplicas || voters.Length != spec.SentinelReplicas)
            health.Degrade("Member counts differ from spec");
        bool prior = TopologyHealth.PriorState(status?.Phase, status?.Members) || status?.CurrentPrimary != null ||
            status?.ReadySentinels > 0 || status?.ReadyDataNodes > 0 || status?.CompletedRestoreUid != null;
        var fresh = !prior && !pass.Inventory.HasVolumes && members.Count == 0 && status?.Members?.Count is null or 0;
        if (prior && TopologyHealth.PermanentLoss(core)) health.Recover("All durable data copies lost");
        var consensus = Consensus(spec, voters, core, members, health);
        if (!fresh && consensus is Observation<string>.Unknown unknown) health.Unknown(unknown.Reason);
        if (consensus is Observation<string>.Known known)
        {
            var address = core.Single(m => m.Name == known.Value).PodAddress;
            if (core.Concat(readers).Any(m => m.Live?.PrimaryEndpoint is { } upstream && upstream.Host != address))
                health.Degrade("Replica follows a different primary");
        }
        return new(core, readers, voters, orphans.ToImmutableArray(), pass.Inventory.Retained.ToImmutableArray(), consensus, pass.Artifacts, health.Verdict(fresh), health.Reasons);
    }

    private static Observation<string> Consensus(ValkeySentinelSpec spec, IReadOnlyList<ObservedMember> voters,
        IReadOnlyList<ObservedMember> core, IReadOnlyList<ObservedMember> members, TopologyHealth health)
    {
        var votes = new List<ValkeyEndpoint>();
        var identities = new HashSet<string>();
        var addresses = new HashSet<string>();
        foreach (var voter in voters)
        {
            if (voter.Live is not { Role: ObservedNodeRole.Sentinel, Vote: { } vote, NativeId: { } id } ||
                vote.Tilt != false || voter.PodTerminating || voter.RecordedNativeId != null && voter.RecordedNativeId != id)
            {
                health.Degrade($"{voter.Name} unavailable or tilted");
                continue;
            }
            if (!identities.Add(id) || !addresses.Add(voter.PodAddress!))
                return new Observation<string>.Unknown("Duplicate voter identity");
            if (!vote.QuorumAvailable || vote.MasterFlags.Any(flag => flag is "s_down" or "o_down" or "disconnected"))
                health.Degrade($"{voter.Name} reports unhealthy quorum or master");
            if (vote.ReportedAddress != vote.Master) return new Observation<string>.Unknown("Sentinel address and master disagree");
            votes.Add(vote.Master);
        }
        if (votes.Count < spec.Quorum) return new Observation<string>.Unknown("Insufficient non-tilted voters");
        if (votes.Distinct().Count() != 1) return new Observation<string>.Unknown("Sentinels disagree");
        if (members.Where(m => m.Tier == MemberTier.Core && m.Live?.Role == ObservedNodeRole.Primary).ToArray() is not [var primary] ||
            !core.Contains(primary) || votes[0] != new ValkeyEndpoint(primary.PodAddress!, ValkeyConfigRenderer.DataPort))
            return new Observation<string>.Unknown("No unique data primary matching Sentinel quorum");
        return new Observation<string>.Known(primary.Name);
    }
}
