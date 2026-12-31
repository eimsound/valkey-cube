using System.Globalization;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Metrics;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;

namespace ValkeyCube.Controllers;

// One instance per target UID. All evidence is disposable on restart.
internal sealed class TopologyPolicyTracker
{
    private readonly Queue<MemberHealthSample[]> health = new();
    private readonly Queue<UtilizationSample> utilization = new();
    private readonly Queue<DateTimeOffset> flaps = new();
    private readonly Dictionary<string, string> primaries = new();
    private DateTimeOffset? lastScale, lastFailover, tlsPending;
    private int? shards;
    private static readonly TimeSpan ReaderDrainGrace = TimeSpan.FromSeconds(2);
    private sealed record DrainIdentity(long? Generation, string? PodUid, string? Address,
        string? PvcUid, string? NativeId, string? RunId);
    private readonly HashSet<DrainIdentity> draining = [];
    private ReadEndpointIdentity? drainWitness;
    private DateTimeOffset? drainedAt;
    private DateTimeOffset? blockedSince;
    private DateTimeOffset? warnedAt;

    internal (TimeSpan Remaining, bool Warn) ObserveDrain(ExecutionSnapshot snapshot, DateTimeOffset now)
    {
        var selectors = (snapshot.Cluster?.Artifacts ?? snapshot.Sentinel!.Artifacts).ServiceSelectors;
        var exiting = (snapshot.Cluster?.Orphans ?? snapshot.Sentinel!.Orphans)
            .Where(m => m.Tier == MemberTier.Reader && m.PodPresence != ObjectPresence.Missing).ToArray();
        var replacements = snapshot.Endpoints.Replacements;
        bool verified = replacements.Count > 0 && selectors != null &&
            (snapshot.Cluster == null || snapshot.Endpoints.ClientPublished) &&
            exiting.All(m => !m.Serving && TopologyHealth.Ready(m) && selectors.Withdrawn(m, snapshot.Members.Values));
        var identities = exiting.Select(m => new DrainIdentity(snapshot.Generation, m.PodUid, m.PodAddress,
            m.PvcUid, m.Live?.NativeId, m.Live?.RunId)).ToHashSet();
        lock (this)
        {
            var witness = drainWitness;
            if (!verified || identities.Count == 0) witness = null;
            else if (witness == null || !replacements.Contains(witness))
                witness = replacements.MinBy(r => r.PodUid, StringComparer.Ordinal);

            // A shrinking batch keeps its grace while the same replacement remains published.
            if (witness == null || witness != drainWitness || !identities.IsSubsetOf(draining)) drainedAt = null;
            drainWitness = witness;
            draining.Clear();
            if (verified) draining.UnionWith(identities);
            if (exiting.Length > 0 && !verified)
            {
                blockedSince ??= now;
                bool warn = now - (warnedAt ?? blockedSince.Value) >= TimeSpan.FromMinutes(1);
                if (warn) warnedAt = now;
                return (ReaderDrainGrace, warn);
            }
            blockedSince = warnedAt = null;
            if (exiting.Length == 0) return (TimeSpan.Zero, false);
            drainedAt ??= now;
            var remaining = ReaderDrainGrace - (now - drainedAt.Value);
            return (remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero, false);
        }
    }

    private static void Append<T>(Queue<T> history, T sample)
    {
        if (history.Count == 512) history.Dequeue();
        history.Enqueue(sample);
    }

    internal void Scaled(DateTimeOffset now)
    {
        lock (this)
        {
            lastScale = now;
            utilization.Clear();
        }
    }

    internal void FailedOver(DateTimeOffset now)
    {
        lock (this) lastFailover = now;
    }

    internal void Dispatched(TransitionPlan plan, DateTimeOffset now)
    {
        lock (this)
        {
            if (plan.Steps.Any(s => s is ControlledClusterFailoverStep or ControlledSentinelFailoverStep))
                lastFailover = now;
            if (plan.OperationKind is "ShardScaleOut" or "ShardScaleIn") Scaled(now);
        }
    }

    internal PlanningPolicyContext Observe(ExecutionSnapshot snapshot, DateTimeOffset now, TransitionStep? step,
        bool missing, bool secondary, string? replacement, ValkeyOperatorMetrics? metrics)
    {
        lock (this)
        {
            var target = snapshot.Target;
            var active = snapshot.Operation is { Phase: not ("Succeeded" or "Failed") } op ? op : null;
            var members = snapshot.Cluster is { } c
                ? c.Shards.SelectMany(s => s.Members).Concat(c.Readers)
                : snapshot.Sentinel!.Core.Concat(snapshot.Sentinel.Voters).Concat(snapshot.Sentinel.Readers);
            var failback = target.Placement.Failback;
            bool Healthy(ObservedMember m) => m.PodReady && !m.PodTerminating && m.PvcBound &&
                m.Live != null && m.Live.Persistence is not ({ Loading: true } or { LastSaveStatus: "err" } or { LastAofWriteStatus: "err" }) &&
                (m.Live.Role != ObservedNodeRole.Replica || m.Live is
                {
                    PrimaryLinkStatus: "up", SyncInProgress: false,
                    ReplicationLagBytes: Observation<long>.Known lag, LastPrimaryAckSeconds: Observation<long>.Known ack
                } && lag.Value <= failback.MaxLagBytes && ack.Value <= failback.MaxAckAgeSeconds);
            var cutoff = now.AddSeconds(-2d * failback.StabilizationSeconds);
            while (health.TryPeek(out var batch) && (batch.Length == 0 || batch[0].At < cutoff)) health.Dequeue();
            tlsPending = members.Any(m => m.Live?.TlsRotationStatus == TlsRotationStatus.PendingReload)
                ? tlsPending ?? now : null;

            void Track(string group, Observation<string> primary)
            {
                if (primary is not Observation<string>.Known known) return;
                if (primaries.TryGetValue(group, out var previous) && previous != known.Value)
                {
                    // Health while serving as primary cannot prove stable replication after demotion.
                    lastFailover = now;
                    health.Clear();
                    if (active is not { Kind: "Failback" or "RollingUpgrade", SourceMember: var source } || source != previous)
                    {
                        Append(flaps, now);
                        metrics?.RecordUnplannedFailover(target);
                    }
                }
                primaries[group] = known.Value;
            }

            if (snapshot.Cluster is { } cluster)
            {
                var ids = cluster.Shards.Select(s => s.ShardId.ToString(CultureInfo.InvariantCulture)).ToHashSet();
                foreach (var stale in primaries.Keys.Except(ids).ToArray()) primaries.Remove(stale);
                // A slotless bootstrap candidate may change as Pods arrive.
                foreach (var shard in cluster.Shards.Where(s => s.Slots.Count > 0 &&
                    cluster.UnassignedSlotRanges.Count == 0 && cluster.ConflictingSlots.Count == 0))
                    Track(shard.ShardId.ToString(CultureInfo.InvariantCulture), shard.PrimaryMember);
                if (shards is > 0 && shards != cluster.Shards.Count) Scaled(now);
                shards = cluster.Shards.Count;
                if (cluster.Health == TopologyHealthVerdict.Healthy && MemoryPercent(snapshot) is decimal percent)
                {
                    // DP4 only collects memory. CPU contributes no scale-out signal.
                    Append(utilization, new(now, percent));
                }
                else utilization.Clear();
            }
            else Track(ValkeyTargetKinds.ValkeySentinel, snapshot.Sentinel!.ConsensusPrimaryMember);

            Append(health, members.Select(m => new MemberHealthSample(m.Name, now, Healthy(m), m.Live?.RunId)).ToArray());
            return new()
            {
                HealthHistory = health.SelectMany(batch => batch).ToArray(),
                UtilizationHistory = utilization.ToArray(),
                FlapHistory = flaps.ToArray(),
                LastFailoverAt = lastFailover,
                LastScaleAt = lastScale,
                TlsPendingSince = tlsPending,
                ActiveBackupBarrierUid = active?.Kind == "BackupBarrier" ? active.RequestUid : null,
                ActiveRestoreBarrierUid = active?.Kind == "Restore" ? active.RequestUid : null,
                DispatchedStep = step,
                ConfigMapMissing = missing,
                OperatorSecondaryPasswordActive = secondary,
                Recovery = ParseReplacement(replacement)
            };
        }
    }

    private static VolumeReplacement? ParseReplacement(string? value) =>
        value?.Split(':') is [var name, var incarnation, var uid] &&
        !string.IsNullOrWhiteSpace(name) && !string.IsNullOrWhiteSpace(uid) &&
        int.TryParse(incarnation, NumberStyles.None, CultureInfo.InvariantCulture, out int n) && n < int.MaxValue
            ? new(name, n, uid) : null;

    private static decimal? MemoryPercent(ExecutionSnapshot snapshot)
    {
        decimal? limit = null;
        if (snapshot.Target.Cluster!.Pod.Resources?.Limits?.GetValueOrDefault("memory") is { } quantity)
        {
            try { limit = new ResourceQuantity(quantity).ToDecimal(); }
            catch (Exception ex) when (ex is FormatException or OverflowException or ArgumentException) { return null; }
        }
        decimal? worst = null;
        foreach (var shard in snapshot.Cluster!.Shards)
        {
            if (shard.PrimaryMember is not Observation<string>.Known primary ||
                snapshot.Members[primary.Value].Live?.Memory is not { UsedMemory: >= 0, UsedMemoryRss: >= 0 } memory) return null;
            var ceiling = memory.MaxMemory is > 0 and var max ? Math.Min(max, limit ?? max) : limit;
            if (ceiling is not > 0) return null;
            decimal percent = Math.Max(memory.UsedMemory, memory.UsedMemoryRss) * 100m / ceiling.Value;
            worst = Math.Max(percent, worst ?? percent);
        }
        return worst;
    }
}
