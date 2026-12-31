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
        var voters = TopologyHealth.Select(members.Where(m => m.Tier == MemberTier.Sentinel), spec.SentinelReplicas, orphans);
        // During concurrent scale-in, a low-ID standalone Pod must not displace
        // the elected owner. Consensus still checks every core Pod, including surplus.
        var reported = voters.Where(TopologyHealth.HealthyVoter).Select(v => v.Live!.Vote!.Master.Host).ToHashSet();
        var core = TopologyHealth.Select(members.Where(m => m.Tier == MemberTier.Core), spec.DataReplicas + 1, orphans,
            m => m.Live?.Role == ObservedNodeRole.Primary && m.PodAddress != null && reported.Contains(m.PodAddress));
        var (readers, exiting) = ReaderPartition.Select(members, [null], spec.ReadReplicas);
        orphans.AddRange(exiting);
        pass.Inventory.SeparateRetained(orphans);
        health.Inspect(pass, target, orphans);
        if (core.Length != spec.DataReplicas + 1 || readers.Length != spec.ReadReplicas || voters.Length != spec.SentinelReplicas)
            health.Degrade("Member counts differ from spec");
        var bootstrap = TopologyHealth.Bootstrap(status);
        if (bootstrap == BootstrapState.Inactive && TopologyHealth.PermanentLoss(core)) health.Recover("All durable data copies lost");
        var consensus = Consensus(spec, status, voters, core, members, health, out var insufficientVotes);
        var fresh = insufficientVotes && (bootstrap == BootstrapState.Started ||
            bootstrap == BootstrapState.Pending && !voters.Any(m => m.PodReady));
        if (!fresh && consensus is Observation<string>.Unknown unknown) health.Unknown(unknown.Reason);
        if (consensus is Observation<string>.Known known)
        {
            var address = core.Single(m => m.Name == known.Value).PodAddress;
            if (core.Concat(readers).Any(m => m.Live is { Role: ObservedNodeRole.Replica } node &&
                (node.PrimaryEndpoint is not { Port: ValkeyConfigRenderer.DataPort } upstream || upstream.Host != address)))
                health.Degrade("Replica is not linked to the elected primary");
        }
        return new(core, readers, voters, orphans.ToImmutableArray(), pass.Inventory.Retained.ToImmutableArray(), consensus, pass.Artifacts, health.Verdict(fresh), health.Reasons);
    }

    private static Observation<string> Consensus(ValkeySentinelSpec spec, ValkeySentinelStatus? status,
        IReadOnlyList<ObservedMember> voters,
        IReadOnlyList<ObservedMember> core, IReadOnlyList<ObservedMember> members, TopologyHealth health, out bool insufficientVotes)
    {
        insufficientVotes = false;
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
            if (vote.ReportedAddress != vote.Master) return new Observation<string>.Unknown("Sentinel address and master disagree");
            if (!TopologyHealth.HealthyVoter(voter))
            {
                health.Degrade($"{voter.Name} reports unhealthy quorum or master");
                continue;
            }
            votes.Add(vote.Master);
        }
        if (votes.Distinct().Count() > 1) return new Observation<string>.Unknown("Sentinels disagree");
        if (votes.Count < spec.Quorum)
        {
            insufficientVotes = true;
            return new Observation<string>.Unknown("Insufficient non-tilted voters");
        }
        var primaries = members.Where(m => m.Tier == MemberTier.Core && m.Live?.Role == ObservedNodeRole.Primary).ToArray();
        if (primaries.Where(m => votes[0].Host == m.PodAddress && votes[0].Port == ValkeyConfigRenderer.DataPort)
            .ToArray() is not [var primary] || !core.Contains(primary))
            return new Observation<string>.Unknown("No unique data primary matching Sentinel quorum");
        // Quorum identifies the winner even when it cannot prove the other
        // copy is disposable. RecoveryRequired keeps both out of Service endpoints.
        var conflicts = new List<ObservedMember>();
        foreach (var peer in primaries.Where(m => m != primary))
        {
            var disposition = TopologyHealth.AssessStandalone(peer, status, primary);
            if (disposition == StandaloneDisposition.Attachable)
                health.Degrade($"{peer.Name} awaiting replica attachment");
            else if (disposition == StandaloneDisposition.RecoveryRequired && core.Contains(peer))
                conflicts.Add(peer);
            else return new Observation<string>.Unknown("Competing data primaries");
        }
        if (conflicts.Count > 0)
        {
            if (health.Verdict(fresh: false) is TopologyHealthVerdict.Unknown or TopologyHealthVerdict.RecoveryRequired)
                return new Observation<string>.Unknown("Uncertain identities among competing data primaries");
            foreach (var peer in conflicts)
                health.Recover($"{peer.Name} may contain writes missing from elected primary {primary.Name}");
        }
        return new Observation<string>.Known(primary.Name);
    }
}
