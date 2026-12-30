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

    private static bool Initial(T resource)
    {
        var cs = (resource as ValkeyCluster)?.Status;
        var ss = (resource as ValkeySentinel)?.Status;
        return (cs?.CompletedRestoreUid ?? ss?.CompletedRestoreUid) == null &&
            (TopologyHealth.InitialPhase(cs?.Phase ?? ss?.Phase) ||
            (cs?.Conditions ?? ss?.Conditions)?.Any(c => c.Type == "Bootstrapping" && c.Status == "True") == true);
    }

    private async Task<ExecutionSnapshot> ObserveAsync(T resource, CancellationToken ct)
    {
        // DP4 treats Paused/Degraded as previously initialized. Preserve the initial
        // bootstrap evidence across those phases without changing the execution root.
        if (resource is ValkeyCluster cluster)
        {
            var view = cluster;
            if (Initial(resource) && !TopologyHealth.InitialPhase(cluster.Status?.Phase))
            {
                view = cluster.DeepCopy();
                view.Status!.Phase = "Bootstrapping";
            }
            return new(cluster, await new ClusterObserver(reader, probe).ObserveAsync(view, ct));
        }
        var sentinel = (ValkeySentinel)(object)resource;
        var input = sentinel;
        if (Initial(resource) && !TopologyHealth.InitialPhase(sentinel.Status?.Phase))
        {
            input = sentinel.DeepCopy();
            input.Status!.Phase = "Bootstrapping";
        }
        return new(sentinel, await new SentinelObserver(reader, probe).ObserveAsync(input, ct));
    }

    private static bool Present(ObservedMember member) => member.PodPresence == ObjectPresence.Present && !member.PodTerminating;
    private static bool Ready(ObservedMember member) => Present(member) && member.PodReady;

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
                    ? null : m.Live?.Role.ToString(),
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
                PvcUid = m.PvcUid,
                NativeId = m.NativeId,
                RunId = m.RunId ?? (prior?.PodUid != null && prior.PodUid == seen?.PodUid ? prior.RunId : null),
                ObservedRole = m.ObservedRole ?? prior?.ObservedRole,
                Zone = m.Zone,
                Ready = m.Ready
            };
        }
        return records.OrderBy(m => m.Name, StringComparer.Ordinal).Select(Apply).ToList();
    }

    private async Task PublishAsync(T resource, ExecutionSnapshot? snapshot, string phase, string reason, string message,
        List<string> warnings, TransitionPlan? plan, bool active, CancellationToken ct)
    {
        var target = snapshot?.Target ?? Target(resource);
        var cs = (resource as ValkeyCluster)?.Status;
        var ss = (resource as ValkeySentinel)?.Status;
        var meta = resource.Metadata;
        var oldConditions = cs?.Conditions ?? ss?.Conditions ?? [];
        ConditionApplyConfiguration Condition(string type, bool value)
        {
            string status = value ? "True" : "False";
            var old = oldConditions.FirstOrDefault(c => c.Type == type);
            bool warning = type == "Degraded" && warnings.Count > 0;
            return new()
            {
                Type = type,
                Status = status,
                ObservedGeneration = meta.Generation,
                Reason = warning ? warnings[0] : reason,
                Message = warning ? string.Join(", ", warnings) : message,
                LastTransitionTime = old?.Status == status ? old.LastTransitionTime : Now.UtcDateTime
            };
        }

        List<ConditionApplyConfiguration> conditions = [
            Condition("Ready", phase == "Ready"), Condition("Progressing", phase is "Progressing" or "Bootstrapping"),
            Condition("Paused", phase == "Paused"), Condition("Degraded", phase is "Degraded" or "RecoveryRequired" || warnings.Count > 0),
            Condition("Bootstrapping", phase == "Bootstrapping" || phase is "Paused" or "Degraded" && Initial(resource))
        ];
        var members = Records(snapshot, plan, cs?.Members ?? ss?.Members ?? []);
        var inventory = snapshot?.Members.Values.ToArray() ?? [];
        var known = inventory.Concat(snapshot?.Cluster?.RetainedPvcs ?? snapshot?.Sentinel?.RetainedPvcs ?? []).ToArray();
        int nextMember = Math.Max(cs?.NextMemberId ?? ss?.NextMemberId ?? 0, Math.Max(plan?.NextMemberId ?? 0,
            known.Select(m => m.MemberId + 1).DefaultIfEmpty().Max()));
        int nextShard = Math.Max(cs?.NextShardId ?? 0, Math.Max(plan?.NextShardId ?? 0,
            known.Select(m => m.ShardId + 1 ?? 0).DefaultIfEmpty().Max()));
        int Readers(bool ready) => inventory.Count(m => m.Tier == MemberTier.Reader && (ready ? Ready(m) : Present(m)));
        var readers = snapshot != null ? Readers(false) : cs?.ReadReplicas ?? ss?.ReadReplicas ?? 0;
        var readyReaders = snapshot != null ? Readers(true) : cs?.ReadyReadReplicas ?? ss?.ReadyReadReplicas ?? 0;
        var selector = WorkloadLabels.FormatReaderSelector(Kind, meta.Name);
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
                ReadReplicas = readers,
                ReadyReadReplicas = readyReaders,
                ReaderSelector = selector,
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
                ReaderSelector = selector,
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
    }

    private static bool Same(object? current, object desired)
    {
        if (current == null) return false;
        var old = JsonNode.Parse(KubeJsonSerializer.Serialize(current, current.GetType()))!.AsObject();
        old.Remove("operation");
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
        if (old["members"] is JsonArray members && next["members"] is JsonArray desiredMembers)
        {
            if (members.Count != desiredMembers.Count) return false;
            var byName = members.ToDictionary(m => m!["name"]!.GetValue<string>(), StringComparer.Ordinal);
            if (desiredMembers.Any(m => !JsonNode.DeepEquals(m, byName.GetValueOrDefault(m!["name"]!.GetValue<string>()))))
                return false;
            old.Remove("members");
            next.Remove("members");
        }
        return JsonNode.DeepEquals(old, next);
    }
}
