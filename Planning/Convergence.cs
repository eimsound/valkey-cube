using System.Collections.Immutable;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Workloads;
using static ValkeyCube.Planning.PlanDecision;
using static ValkeyCube.Planning.PlanBlockKind;

namespace ValkeyCube.Planning;

internal sealed partial class Planner
{
    private bool CaughtUp(ObservedMember m) => Ready(m) &&
        TopologyHealth.Linked(m.Live, Primary(m.ShardId).PodAddress) && m.Live is
        {
            ReplicationLagBytes: Observation<long>.Known { Value: >= 0 } lag
        } && lag.Value <= placement.Failback.MaxLagBytes;

    private static bool HasGhosts(ObservedMember voter, IEnumerable<ObservedMember> members)
    {
        var vote = voter.Live!.Vote!;
        var addresses = members.Where(m => m.PodPresence == ObjectPresence.Present && !m.PodTerminating)
            .Select(m => m.PodAddress).ToHashSet();
        return vote.Replicas.Concat(vote.OtherSentinels).Any(e => !addresses.Contains(e.Host));
    }

    private PlanDecision? Drift()
    {
        bool project = artifacts.AclSecretResourceVersion == null || policy.ConfigMapMissing;
        var reload = Active.Where(m => project || m.Live!.AclDrifted).ToArray();
        if (reload.Length > 0)
        {
            ProjectFiles();
            foreach (var m in reload) Add(new AclLoadStep(m.Name, m.Live!.NativeId ?? m.Live.RunId), m);
            return Emit("AclSync");
        }
        var configured = new Dictionary<string, string>(cluster?.Config ?? sentinel?.Config ?? [], StringComparer.OrdinalIgnoreCase);
        string DesiredValue(string key, ConfigDriftEntry entry)
        {
            if (!ValkeyConfigSchema.TryGetDataRule(key, out var rule)) return entry.Desired;
            return configured.GetValueOrDefault(key, rule.DefaultValue92);
        }
        foreach (var m in Active.Where(m => m.Live!.DynamicConfigDrift.Count > 0))
        {
            // DP4 selects the active aliases and normalizes persistence and TLS directives.
            var runtime = m.Live!;
            var directives = runtime.DynamicConfigDrift
                .Where(k => ValkeyConfigSchema.ManageDataDirective(k.Key, configured))
                .OrderBy(k => k.Key, StringComparer.Ordinal)
                .Select(k => KeyValuePair.Create(k.Key, m.Tier == MemberTier.Sentinel ? k.Value.Desired : DesiredValue(k.Key, k.Value))).ToImmutableArray();
            if (directives.IsEmpty) continue;
            if (steps.Count == 0) ProjectFiles();
            if (m.Tier == MemberTier.Sentinel)
                Add(new SentinelSetStep(m.Name, runtime.NativeId!, sentinel!.PrimaryName, directives), m);
            else
                Add(new DynamicConfigSetStep(m.Name, runtime.NativeId ?? runtime.RunId, directives, ct == null), m);
        }
        if (steps.Count > 0) return Emit("ConfigSync");

        // RESET forgets peer Sentinels as well as retired readers. A successful
        // command does not mean this voter can already pass CKQUORUM again.
        if (sentinel != null)
        {
            var healthy = Active.Where(m => m.Tier == MemberTier.Sentinel && TopologyHealth.HealthyVoter(m)).ToArray();
            var voter = healthy.FirstOrDefault(m => HasGhosts(m, Active));
            if (voter != null)
            {
                if (healthy.Length - 1 < sentinel.Quorum)
                    return new Blocked(AwaitingSentinelQuorum,
                        $"Deferring reset of {voter.Name}. Need {sentinel.Quorum} other healthy voters during rediscovery",
                        TimeSpan.FromSeconds(2));
                Add(new SentinelResetStep(voter.Name, voter.Live!.NativeId!, sentinel.PrimaryName), voter);
                return Emit("ConfigSync");
            }
        }

        var interval = TimeSpan.FromSeconds((cluster?.Tls ?? sentinel!.Tls).AutoReloadIntervalSeconds);
        bool expired = interval == TimeSpan.Zero || policy.TlsPendingSince is { } since && now - since >= interval;
        bool Restart(ObservedMember m) => m.ImageDrifted || m.PodTemplateDrifted || m.StaticConfigDrifted ||
            expired && m.Live!.TlsRotationStatus == TlsRotationStatus.PendingReload;
        var drift = Active.Where(Restart).ToArray();
        if (drift.Length == 0)
        {
            // An override can be removed without requiring a runtime reset (e.g. maxclients).
            if (artifacts.DataConfigDrifted)
            {
                ProjectFiles();
                return Emit("ConfigSync");
            }
            if (Active.Any(m => m.Live!.TlsRotationStatus == TlsRotationStatus.PendingReload))
                return new Blocked(Stabilizing, "Waiting for certificate reload", (policy.TlsPendingSince ?? now) + interval - now);
            return null;
        }

        var candidate = drift.FirstOrDefault(m => m.Tier == MemberTier.Reader) ??
            drift.FirstOrDefault(m => m.Tier == MemberTier.Core && m.Live!.Role == ObservedNodeRole.Replica) ??
            drift.FirstOrDefault(m => m.Tier == MemberTier.Sentinel) ?? drift.First();
        if (sentinel != null && Active.Count(m => m.Tier == MemberTier.Sentinel && m != candidate && TopologyHealth.HealthyVoter(m)) < sentinel.Quorum)
            return Wait("Restart would lose healthy voter quorum");
        if (candidate.Tier == MemberTier.Core)
        {
            var group = Active.Where(m => m.Tier == MemberTier.Core && m.ShardId == candidate.ShardId).ToArray();
            if (group.Any(m => ct != null && m.Live!.ClusterState != "ok") ||
                group.Any(m => m != candidate && m.Live!.Role == ObservedNodeRole.Replica && !CaughtUp(m)))
                return Wait("Waiting for shard health and replica catch-up");
            if (candidate.Live!.Role == ObservedNodeRole.Primary)
            {
                var targets = group.Where(m => m != candidate).ToArray();
                if (targets.Length != replicas || targets.Any(m => Restart(m) || !CaughtUp(m)))
                    return Wait("All core replicas must be upgraded and caught up before failover");
                return Switch(candidate, targets[0], "RollingUpgrade");
            }
        }
        ProjectFiles();
        Evict(candidate, null);
        return Emit("RollingUpgrade");
    }

    private PlanDecision Switch(ObservedMember primary, ObservedMember target, string kind)
    {
        if (ct != null)
        {
            if (primary.Live!.ClusterState != "ok" || target.Live!.ClusterState != "ok")
                return Wait("Waiting for healthy cluster state");
            Add(new ControlledClusterFailoverStep(target.Name, target.Live.NativeId!, primary.Name,
                primary.Live.NativeId!, Epoch), primary, target);
        }
        else
        {
            var voters = Active.Where(m => m.Tier == MemberTier.Sentinel && TopologyHealth.HealthyVoter(m)).ToArray();
            if (voters.Length < sentinel!.Quorum) return Wait("No healthy Sentinel quorum");
            if (Active.Any(m => m.Tier == MemberTier.Core && m.Name != primary.Name && !CaughtUp(m)))
                return Wait("All eligible Sentinel candidates must be caught up");
            var voter = voters[0];
            Add(new ControlledSentinelFailoverStep(voter.Name, voter.Live!.NativeId!, sentinel.PrimaryName,
                primary.Name), voter, primary);
        }
        return Emit(kind);
    }

    private PlanDecision? Failback()
    {
        var spec = placement.Failback;
        if (!spec.Enabled) return null;
        var counts = zones.ToDictionary(z => z, _ => 0);
        foreach (var owner in desired.Where(d => d.Member.Role == MemberRole.Primary))
        {
            var zone = Known(owner.Seen!.Zone);
            if (ct != null && zone == null) return null;
            if (zone != null && counts.ContainsKey(zone)) counts[zone]++;
        }
        bool imbalanced = ct != null && counts.Count > 1 && counts.Values.Max() - counts.Values.Min() > placement.SpreadMaxSkew;
        Blocked? pending = null;
        var candidates = desired.Where(d => d.Member.Role == MemberRole.Replica).Select(d => d.Seen!);
        foreach (var target in candidates)
        {
            var primary = Primary(target.ShardId);
            var from = Known(primary.Zone);
            var to = Known(target.Zone);
            bool across = ct != null && from != to;
            if (imbalanced ? !across : target.MemberId != 0) continue;
            // Even a canonical failback must not just swap a 2:1 split for 1:2.
            if (across && (from == null || to == null || !counts.TryGetValue(from, out var source) ||
                !counts.TryGetValue(to, out var dest) || source - dest < 2)) continue;

            if (!CaughtUp(target) || target.Live!.LastPrimaryAckSeconds is not Observation<long>.Known { Value: >= 0 } ack ||
                ack.Value > spec.MaxAckAgeSeconds)
            {
                pending ??= Wait("Failback needs known low lag and recent acknowledgement");
                continue;
            }

            var samples = policy.HealthHistory.Where(s => s.Member == target.Name && s.At <= now).ToArray();
            bool Good(MemberHealthSample s) => s.Healthy && (s.RunId == null || s.RunId == target.Live.RunId);
            var reset = samples.Where(s => !Good(s)).Max(s => (DateTimeOffset?)s.At);
            var start = samples.Where(s => Good(s) && (!reset.HasValue || s.At > reset)).Min(s => (DateTimeOffset?)s.At);
            var remaining = (start ?? now).AddSeconds(spec.StabilizationSeconds) - now;
            if (remaining > TimeSpan.Zero)
            {
                pending ??= new Blocked(Stabilizing, "Waiting for continuous target health", remaining);
                continue;
            }
            if (policy.LastFailoverAt is { } last && now < last.AddSeconds(spec.CooldownSeconds))
                return new Blocked(CooldownActive, "Failover cooldown", last.AddSeconds(spec.CooldownSeconds) - now);
            var flaps = policy.FlapHistory.Where(t => t <= now && t > now.AddSeconds(-spec.FlapWindowSeconds)).Order().ToArray();
            if (flaps.Length >= spec.MaxFlapsInWindow)
                return new Blocked(FlapCircuitOpen, "Failover budget exhausted",
                    flaps[^spec.MaxFlapsInWindow].AddSeconds(spec.FlapWindowSeconds) - now);
            var decision = Switch(primary, target, "Failback");
            if (decision is not Blocked blocked) return decision;
            pending ??= blocked;
        }
        if (pending != null) return pending;
        return imbalanced && placement.StrictZoneQuorum
            ? new Blocked(ZoneQuorumUnsafe, "No replica can improve primary distribution") : null;
    }
}
