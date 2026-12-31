using System.Text.Json.Nodes;
using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Apply;
using KubeMachinery.Serialization;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;

namespace ValkeyCube.Controllers;

internal sealed partial class TopologyReconciler<T>
{
    private static ValkeyOperationRecord? Operation(T resource) =>
        (resource as ValkeyCluster)?.Status?.Operation ?? (resource as ValkeySentinel)?.Status?.Operation;

    private static TopologyHealthVerdict Health(ExecutionSnapshot snapshot) =>
        snapshot.Cluster?.Health ?? snapshot.Sentinel!.Health;

    private static BootstrapState Bootstrap(T resource, ExecutionSnapshot? snapshot)
    {
        var previous = resource is ValkeyCluster cluster
            ? TopologyHealth.Bootstrap(cluster.Status)
            : TopologyHealth.Bootstrap(((ValkeySentinel)(object)resource).Status);
        if (snapshot == null || previous == BootstrapState.Inactive) return previous;

        // Coverage or consensus ends bootstrap even if another check blocks Ready.
        // Only a fresh observation can start it. An outage can interrupt existing work.
        if (snapshot.Cluster?.AssignedSlotCount == 16384 ||
            snapshot.Sentinel?.ConsensusPrimaryMember is Observation<string>.Known)
            return BootstrapState.Inactive;
        return previous == BootstrapState.Started || Health(snapshot) == TopologyHealthVerdict.Unbootstrapped
            ? BootstrapState.Started : BootstrapState.Inactive;
    }

    private async Task<ExecutionSnapshot> ObserveAsync(T resource, CancellationToken ct)
    {
        if (resource is ValkeyCluster cluster)
            return new(cluster, await new ClusterObserver(reader, probe, observationOptions).ObserveAsync(cluster, ct));
        var sentinel = (ValkeySentinel)(object)resource;
        return new(sentinel, await new SentinelObserver(reader, probe, observationOptions).ObserveAsync(sentinel, ct));
    }

    private static bool Present(ObservedMember member) => member.PodPresence == ObjectPresence.Present && !member.PodTerminating;
    private static bool Ready(ObservedMember member) =>
        Present(member) && member.PodReady && member.Live?.AppendOnlyDrift == null;

    private static List<ValkeyMemberRecordApplyConfiguration> Records(ExecutionSnapshot? snapshot,
        TransitionPlan? plan, IReadOnlyList<ValkeyMemberRecord> previous)
    {
        var records = plan?.DesiredMembers ?? previous;
        if (plan == null && snapshot != null)
        {
            var desired = snapshot.Cluster is { } cluster
                ? cluster.Shards.SelectMany(s => s.Members).Concat(cluster.Readers)
                : snapshot.Sentinel!.Core.Concat(snapshot.Sentinel.Voters).Concat(snapshot.Sentinel.Readers);
            records = desired.Select(m => new ValkeyMemberRecord
            {
                Name = m.Name,
                Tier = m.Tier.ToString(),
                ShardId = m.ShardId,
                MemberId = m.MemberId,
                Incarnation = m.Incarnation,
                PodUid = m.PodPresence == ObjectPresence.Conflicting ? m.RecordedPodUid : m.PodUid,
                PvcName = m.PvcName,
                PvcUid = m.RecordedPvcUid ?? m.PvcUid,
                NativeId = m.RecordedNativeId ?? m.Live?.NativeId,
                RunId = m.Live?.RunId,
                ObservedRole = m.Live?.Role == ObservedNodeRole.Primary && snapshot.IsUnattached(m)
                    ? previous.FirstOrDefault(r => r.Name == m.Name)?.ObservedRole : m.Live?.Role.ToString(),
                Zone = (m.Zone as Observation<string>.Known)?.Value,
                Ready = Ready(m)
            }).ToList();
        }
        // Provision and recovery can emit a plan while other members are unreachable.
        // Role history follows the volume incarnation, run identity follows the Pod.
        var history = previous.ToDictionary(m => m.Name, StringComparer.Ordinal);
        ValkeyMemberRecordApplyConfiguration Apply(ValkeyMemberRecord m)
        {
            var seen = snapshot?.Members.GetValueOrDefault(m.Name);
            var prior = history.GetValueOrDefault(m.Name);
            if (seen?.Live != null || prior?.Incarnation != m.Incarnation) prior = null;
            return new()
            {
                Name = m.Name,
                Tier = m.Tier,
                ShardId = m.ShardId,
                MemberId = m.MemberId,
                Incarnation = m.Incarnation,
                PodUid = m.PodUid,
                PvcName = m.PvcName,
                // A same-name claim discovered after Pod loss is not proof of the original volume.
                PvcUid = snapshot?.Cluster != null && seen is { Tier: MemberTier.Core, PodPresence: ObjectPresence.Missing }
                    && prior?.NativeId != null ? prior.PvcUid : m.PvcUid,
                NativeId = m.NativeId,
                RunId = m.RunId ?? (prior?.PodUid != null && prior.PodUid == seen?.PodUid ? prior.RunId : null),
                ObservedRole = m.ObservedRole ?? prior?.ObservedRole,
                Zone = m.Zone,
                Ready = seen?.Live?.AppendOnlyDrift != null ? false : m.Ready
            };
        }
        return records.OrderBy(m => m.Name, StringComparer.Ordinal).Select(Apply).ToList();
    }

    private static List<ValkeyShardReaderStatusApplyConfiguration> ReaderCoverage(ObservedClusterTopology cluster,
        ValkeyClusterSpec spec, IReadOnlyList<ValkeyMemberRecordApplyConfiguration> members)
    {
        var shards = cluster.Shards.ToDictionary(s => s.ShardId);
        var desired = members.Where(m => m.Tier == nameof(MemberTier.Core)).Select(m => m.ShardId).OfType<int>().ToHashSet();
        var retained = cluster.Readers.ToLookup(m => m.ShardId);
        var current = cluster.Readers.Concat(cluster.Orphans)
            .Where(m => m.Tier == MemberTier.Reader && Present(m)).ToLookup(m => m.ShardId);
        var result = new List<ValkeyShardReaderStatusApplyConfiguration>();
        foreach (var id in desired.Union(current.Select(g => g.Key).OfType<int>()).Order())
        {
            var shard = shards.GetValueOrDefault(id);
            var primary = shard is { Slots.Count: > 0, PrimaryMember: Observation<string>.Known owner }
                ? shard.Members.SingleOrDefault(m => m.Name == owner.Value) : null;
            int ready = desired.Contains(id) && primary != null && TopologyHealth.ReadyPrimary(primary) &&
                primary.Live!.ClusterState == "ok" ? retained[id].Count(m => Ready(m) && TopologyHealth.Ready(m) &&
                    m.Live!.ClusterState == "ok" && TopologyHealth.Linked(m.Live, primary.PodAddress)) : 0;
            result.Add(new()
            {
                ShardId = id,
                DesiredReaders = desired.Contains(id) ? spec.ReadersPerShard : 0,
                CurrentReaders = current[id].Count(),
                ReadyReaders = ready
            });
        }
        return result;
    }

    private List<ConditionApplyConfiguration> Conditions(V1ObjectMeta meta, List<V1Condition> previous,
        string phase, string reason, string message, List<string> warnings, BootstrapState bootstrap, ExecutionSnapshot? snapshot)
    {
        var now = Now.UtcDateTime;
        ConditionApplyConfiguration Condition(string type, bool value, string why, string detail)
        {
            string status = value ? "True" : "False";
            var old = previous.FirstOrDefault(c => c.Type == type);
            return new()
            {
                Type = type,
                Status = status,
                ObservedGeneration = meta.Generation,
                Reason = why,
                Message = detail,
                LastTransitionTime = old?.Status == status ? old.LastTransitionTime : now
            };
        }

        bool failure = phase is "Degraded" or "RecoveryRequired";
        var readiness = phase switch
        {
            "Bootstrapping" => "Waiting for initial setup to finish",
            "Progressing" => "Waiting for the desired topology to converge",
            "Paused" => "Reconciliation is paused for maintenance",
            _ => $"Topology is not ready. {message}"
        };
        var warningReason = warnings.FirstOrDefault();
        var warning = string.Join(", ", warnings);
        if (snapshot?.Sentinel is { } sentinel && SentinelCleanup.RequiresAllVoters(snapshot.Target.Sentinel!) &&
            sentinel.Voters.Any(v => SentinelCleanup.HasGhosts(v, snapshot.Members.Values)))
        {
            warningReason ??= "SentinelCleanupDeferred";
            if (warning.Length > 0) warning += ". ";
            warning += "Stale Sentinel entries retained because RESET would interrupt the required quorum of all voters";
        }
        List<ConditionApplyConfiguration> conditions = [
            phase == "Ready"
                ? Condition("Ready", true, reason, message)
                : Condition("Ready", false, "NotReady", readiness),
            phase switch
            {
                "Progressing" or "Bootstrapping" => Condition("Progressing", true, reason, message),
                "Ready" => Condition("Progressing", false, "Converged", "No topology changes are pending"),
                _ => Condition("Progressing", false, "NotProgressing", "Topology reconciliation is not progressing")
            },
            phase == "Paused"
                ? Condition("Paused", true, reason, message)
                : Condition("Paused", false, "NotPaused", "Maintenance is not paused"),
            failure
                ? Condition("Degraded", true, reason, warningReason == null ? message : $"{message}. {warning}")
                : warningReason != null
                    ? Condition("Degraded", true, warningReason, warning)
                    : Condition("Degraded", false, "NoDegradation", "No degradation reported"),
            phase switch
            {
                "Bootstrapping" => Condition("Bootstrapping", true, "Initializing", $"Initial setup is in progress. {message}"),
                "Paused" when bootstrap == BootstrapState.Started =>
                    Condition("Bootstrapping", true, "BootstrapPaused", "Initial topology setup is paused"),
                "Degraded" when bootstrap == BootstrapState.Pending =>
                    Condition("Bootstrapping", true, TopologyHealth.AwaitingInitialObservation, $"Initial observation is blocked. {message}"),
                "Degraded" when bootstrap == BootstrapState.Started =>
                    Condition("Bootstrapping", true, "BootstrapBlocked", $"Initial setup is blocked. {message}"),
                "Ready" or "Progressing" =>
                    Condition("Bootstrapping", false, "BootstrapComplete", "Initial topology setup is complete"),
                _ => Condition("Bootstrapping", false, "NotBootstrapping", "Initial topology setup is inactive")
            }
        ];
        if (snapshot?.Endpoints.Read is { } route)
            conditions.Add(Condition("ReadServiceAvailable", route.Available, route.Reason.ToString(),
                route.Available ? "The read Service has a ready endpoint for a verified replica" :
                    "The read Service has no ready endpoint for a verified replica"));
        if (phase == "RecoveryRequired")
            conditions.Add(Condition("RecoveryRequired", true, reason, message));
        else if (previous.Any(c => c.Type == "RecoveryRequired"))
            conditions.Add(Condition("RecoveryRequired", false, "RecoveryCleared", "Volume recovery is no longer requested"));
        return conditions;
    }

    private async Task PublishAsync(T resource, ExecutionSnapshot? snapshot, string phase, string reason, string message,
        List<string> warnings, TransitionPlan? plan, bool active, CancellationToken ct)
    {
        var target = snapshot?.Target ?? Target(resource);
        var cs = (resource as ValkeyCluster)?.Status;
        var ss = (resource as ValkeySentinel)?.Status;
        var meta = resource.Metadata;
        var bootstrap = Bootstrap(resource, snapshot);
        if (phase == "Progressing" && bootstrap == BootstrapState.Started) phase = "Bootstrapping";
        var previous = cs?.Conditions ?? ss?.Conditions ?? [];
        var conditions = Conditions(meta, previous, phase, reason, message, warnings, bootstrap, snapshot);
        var members = Records(snapshot, plan, cs?.Members ?? ss?.Members ?? []);
        var inventory = snapshot?.Members.Values.ToArray() ?? [];
        var known = inventory.Concat(snapshot?.Cluster?.RetainedPvcs ?? snapshot?.Sentinel?.RetainedPvcs ?? []).ToArray();
        int nextMember = Math.Max(cs?.NextMemberId ?? ss?.NextMemberId ?? 0, Math.Max(plan?.NextMemberId ?? 0,
            known.Select(m => m.MemberId + 1).DefaultIfEmpty().Max()));
        int nextShard = Math.Max(cs?.NextShardId ?? 0, Math.Max(plan?.NextShardId ?? 0,
            known.Select(m => m.ShardId + 1 ?? 0).DefaultIfEmpty().Max()));
        int Readers(bool ready) => inventory.Count(m => m.Tier == MemberTier.Reader && (ready ? Ready(m) : Present(m)));
        var coverage = snapshot?.Cluster is { } observed ? ReaderCoverage(observed, target.Cluster!, members) :
            cs?.ReaderCoverage?.Select(s => new ValkeyShardReaderStatusApplyConfiguration
            {
                ShardId = s.ShardId,
                DesiredReaders = s.DesiredReaders,
                CurrentReaders = s.CurrentReaders,
                ReadyReaders = s.ReadyReaders
            }).ToList();
        var readers = snapshot != null ? Readers(false) : cs?.CurrentReaders ?? ss?.ReadReplicas ?? 0;
        var readyReaders = coverage?.Sum(s => s.ReadyReaders ?? 0) ??
            (snapshot != null ? Readers(true) : cs?.ReadyReaders ?? ss?.ReadyReadReplicas ?? 0);
        int readyCore = inventory.Count(m => m.Tier == MemberTier.Core && Ready(m));
        int readyVoters = snapshot?.Sentinel?.Voters.Count(Ready) ?? ss?.ReadySentinels ?? 0;
        int readyShards = snapshot?.Cluster?.Shards.Count(s => s.PrimaryMember is Observation<string>.Known &&
            s.Slots.Count > 0 && s.Members.Count == target.Cluster!.ReplicasPerShard + 1 &&
            s.Members.All(m => Ready(m) && m.Live?.ClusterState == "ok")) ?? cs?.ReadyShards ?? 0;
        var lag = inventory.Where(m => m.Live?.Role == ObservedNodeRole.Replica)
            .Select(m => m.Live!.ReplicationLagBytes).OfType<Observation<long>.Known>().Max(v => (long?)v.Value);
        metrics?.Update(target, new(snapshot != null && Health(snapshot) == TopologyHealthVerdict.Healthy, phase,
            target.Cluster?.Shards, target.Cluster == null ? null : readyShards, readyCore,
            target.Sentinel == null ? null : readyVoters, readers, readyReaders, active, lag));

        var options = new ApplyOptions { FieldManager = target.FieldManager, Force = true };
        if (target.Cluster != null)
        {
            var status = new ValkeyClusterStatusApplyConfiguration
            {
                ObservedGeneration = meta.Generation,
                Phase = phase,
                DesiredReaders = target.Cluster.DesiredReaders(),
                CurrentReaders = readers,
                ReadyReaders = readyReaders,
                ShardsWithReadyReaders = coverage?.Count(s => s.ReadyReaders > 0) ?? 0,
                ReaderCoverage = coverage,
                Members = members,
                Conditions = conditions,
                NextMemberId = nextMember,
                NextShardId = nextShard,
                ReadyShards = readyShards,
                CurrentShards = snapshot?.Cluster?.Shards.Count(s => s.Members.Any(Present)) ?? cs?.CurrentShards ?? 0
            };
            if (!Same(cs, status))
                await client.Status().ApplyAsync(ValkeyClusterApplyConfiguration.Create(meta.Name, target.Namespace)
                    .WithUid(target.Uid).WithStatus(status), options, ct);
        }
        else
        {
            var status = new ValkeySentinelStatusApplyConfiguration
            {
                ObservedGeneration = meta.Generation,
                Phase = phase,
                ReadReplicas = readers,
                ReadyReadReplicas = readyReaders,
                ReaderSelector = WorkloadLabels.FormatReaderSelector(Kind, meta.Name),
                Members = members,
                Conditions = conditions,
                NextMemberId = nextMember,
                ReadyDataNodes = snapshot?.Sentinel?.Core.Count(Ready) ?? ss?.ReadyDataNodes ?? 0,
                ReadySentinels = readyVoters,
                CurrentPrimary = (snapshot?.Sentinel?.ConsensusPrimaryMember as Observation<string>.Known)?.Value ?? ss?.CurrentPrimary
            };
            if (!Same(ss, status))
                await client.Status().ApplyAsync(ValkeySentinelApplyConfiguration.Create(meta.Name, target.Namespace)
                    .WithUid(target.Uid).WithStatus(status), options, ct);
        }
        if (phase == "RecoveryRequired" && !previous.Any(c => c.Type == phase && c.Status == "True" && c.Message == message))
            recorder?.Event(resource, "Warning", phase, message);
    }

    private static bool Same(object? current, object desired)
    {
        if (current == null) return false;
        var old = JsonNode.Parse(KubeJsonSerializer.Serialize(current, current.GetType()))!.AsObject();
        old.Remove("operation");
        old.Remove("coldBaseline");
        old.Remove("coldRestart");
        old.Remove("topologyRetries");
        old.Remove("completedRestoreUid");
        var next = JsonNode.Parse(KubeJsonSerializer.Serialize(desired, desired.GetType()))!.AsObject();
        // Conditions are a map. Ignore ordering and unrelated condition owners.
        if (old["conditions"] is JsonArray existing && next["conditions"] is JsonArray wanted)
        {
            if (wanted.Any(condition => !existing.Any(item => JsonNode.DeepEquals(item, condition)))) return false;
            old.Remove("conditions");
            next.Remove("conditions");
        }
        // SSA preserves map insertion order when a reader or shard is added.
        foreach (var (field, key) in new[] { ("members", "name"), ("readerCoverage", "shardId") })
        {
            if (old[field] is not JsonArray entries || next[field] is not JsonArray wantedEntries) continue;
            if (entries.Count != wantedEntries.Count) return false;
            var byKey = entries.ToDictionary(m => m![key]!.ToString(), StringComparer.Ordinal);
            if (wantedEntries.Any(m => !JsonNode.DeepEquals(m, byKey.GetValueOrDefault(m![key]!.ToString()))))
                return false;
            old.Remove(field);
            next.Remove(field);
        }
        return JsonNode.DeepEquals(old, next);
    }
}
