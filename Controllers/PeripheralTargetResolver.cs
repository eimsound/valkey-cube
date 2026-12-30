using System.Text;
using System.Text.Json.Nodes;
using ControllerRuntime;
using ControllerRuntime.Client;
using ControllerRuntime.Reconcile;
using k8s;
using k8s.Models;
using KubeMachinery.Apply;
using KubeMachinery.Meta;
using KubeMachinery.Schema;
using KubeMachinery.Serialization;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Workloads;

namespace ValkeyCube.Controllers;

internal sealed class PeripheralTarget(ValkeyCluster? cluster, ValkeySentinel? sentinel)
{
    internal WorkloadTarget Workload { get; } = cluster != null ? new(cluster) : new(sentinel!);
    internal string Uid => Workload.Uid;
    internal bool Paused => (Workload.Cluster?.Maintenance ?? Workload.Sentinel!.Maintenance).Paused;
    internal bool Deleting => (cluster?.Metadata ?? sentinel!.Metadata).DeletionTimestamp != null;
    internal string? Phase => cluster?.Status?.Phase ?? sentinel?.Status?.Phase;
    internal string? Completed => cluster?.Status?.CompletedRestoreUid ?? sentinel?.Status?.CompletedRestoreUid;
    internal ValkeyOperationRecord? Operation => cluster?.Status?.Operation ?? sentinel?.Status?.Operation;
    internal bool Holds(string kind, string uid) => Operation is { Phase: not ("Succeeded" or "Failed") } op &&
        op.Kind == kind && op.RequestUid == uid;

    internal async Task<ExecutionSnapshot> ObserveAsync(IReader reader, IValkeyNodeProbe? probe, CancellationToken ct) =>
        cluster != null ? new(cluster, await new ClusterObserver(reader, probe).ObserveAsync(cluster, ct)) :
            new(sentinel!, await new SentinelObserver(reader, probe).ObserveAsync(sentinel!, ct));

    internal bool OwnsAcl(V1Secret secret) => Label(secret, WorkloadLabels.TargetUid) == Uid &&
        secret.Metadata.OwnerReferences?.Any(o => o.Controller == true && o.Uid != Uid) != true;

    internal static string? Label(IKubernetesObject<V1ObjectMeta> obj, string key) =>
        obj.Metadata.Labels?.TryGetValue(key, out var value) == true ? value : null;
}

internal static class Peripheral
{
    internal static ReconcileResult After(int seconds) => ReconcileResult.After(TimeSpan.FromSeconds(seconds));
    internal static DateTimeOffset Utc(DateTime value) => new(DateTime.SpecifyKind(value, DateTimeKind.Utc));

    internal static async Task<T?> ReadAsync<T>(this IReader reader, NamespacedName key, CancellationToken ct)
        where T : class, IKubernetesObject<V1ObjectMeta>
    {
        try { return await reader.GetAsync<T>(key, ct); }
        catch (Exception e) when (KubeErrorHelper.IsNotFound(e)) { return null; }
    }

    internal static async Task<PeripheralTarget?> ResolveAsync(this IReader reader, string ns, ValkeyTargetReference reference, CancellationToken ct)
    {
        var key = new NamespacedName(ns, reference.Name);
        if (reference.Kind == ValkeyTargetKinds.ValkeyCluster && await reader.ReadAsync<ValkeyCluster>(key, ct) is { } cluster)
            return new(cluster, null);
        if (reference.Kind == ValkeyTargetKinds.ValkeySentinel && await reader.ReadAsync<ValkeySentinel>(key, ct) is { } sentinel)
            return new(null, sentinel);
        return null;
    }

    internal static async Task<ReconcileResult> FinalizerAsync<T>(this IKubeClient client, T obj, string key, CancellationToken ct)
        where T : class, IKubernetesObject<V1ObjectMeta>
    {
        var patch = new MergeFromPatch(obj, optimisticLock: true);
        bool deleting = obj.Metadata.DeletionTimestamp != null;
        if (deleting) ControllerUtil.RemoveFinalizer(obj, key);
        else ControllerUtil.AddFinalizer(obj, key);
        await client.PatchAsync(obj, patch, cancellationToken: ct);
        return deleting ? ReconcileResult.Empty : ReconcileResult.RequeueNow();
    }

    internal static async Task DeleteOwnedAsync<T>(this IKubeClient client, T obj, CancellationToken ct)
        where T : class, IKubernetesObject<V1ObjectMeta>
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(obj.Metadata.Uid);
        try { await client.DeleteAsync(obj, new DeleteOptions { PreconditionsUid = obj.Metadata.Uid, PropagationPolicy = "Background" }, ct); }
        catch (Exception e) when (KubeErrorHelper.IsNotFound(e)) { }
    }

    internal static async Task<List<ValkeyUser>> CandidatesAsync(this IReader reader, WorkloadTarget target, CancellationToken ct) =>
        (await reader.ListAsync<ValkeyUser>(new() { Namespace = target.Namespace }, ct))
        .Where(u => u.Metadata.DeletionTimestamp == null && u.Spec?.TargetRef.Kind == target.Names.Kind &&
            u.Spec.TargetRef.Name == target.Names.Name && (u.Status?.TargetUid == null || u.Status.TargetUid == target.Uid) &&
            ValkeyAclPolicy.GetValidationError(u.Spec) == null)
        .OrderBy(u => u.Metadata.CreationTimestamp).ThenBy(u => u.Metadata.Name, StringComparer.Ordinal)
        .DistinctBy(u => u.Spec!.Username).ToList();

    internal static async Task<List<ApplicationUser>> UsersAsync(this IReader reader, string ns, List<ValkeyUser> candidates, CancellationToken ct)
    {
        var users = new List<ApplicationUser>();
        foreach (var user in candidates)
        {
            var reference = user.Spec!.PasswordSecretRef;
            var secret = await reader.ReadAsync<V1Secret>(new(ns, reference.Name), ct);
            if (secret?.Data?.TryGetValue(reference.Key, out var data) != true || data is not { Length: > 0 }) continue;
            try { users.Add(new(user.Spec, new UTF8Encoding(false, true).GetString(data))); }
            catch (DecoderFallbackException) { }
        }
        return users;
    }

    internal static InternalCredentialBundle? Credentials(V1Secret secret)
    {
        try { return InternalCredentialBundle.FromSecret(secret); }
        catch (Exception e) when (e is ArgumentException or InvalidOperationException) { return null; }
    }

    internal static List<ConditionApplyConfiguration> Conditions(V1ObjectMeta meta, List<V1Condition>? previous,
        DateTimeOffset now, string reason, bool ready, bool degraded, string? message = null, bool? suspended = null)
    {
        ConditionApplyConfiguration Condition(string type, bool value)
        {
            var old = previous?.FirstOrDefault(c => c.Type == type);
            string status = value ? "True" : "False";
            return new()
            {
                Type = type,
                Status = status,
                Reason = reason,
                Message = message ?? reason,
                ObservedGeneration = meta.Generation,
                LastTransitionTime = old?.Status == status ? old.LastTransitionTime : now.UtcDateTime
            };
        }
        List<ConditionApplyConfiguration> conditions = [Condition("Ready", ready),
            Condition("Progressing", !ready && !degraded && suspended != true), Condition("Degraded", degraded)];
        if (suspended.HasValue) conditions.Add(Condition("Suspended", suspended.Value));
        return conditions;
    }

    internal static T Project<T>(object? current) where T : new() => current == null ? new() :
        KubeJsonSerializer.Deserialize<T>(KubeJsonSerializer.Serialize(current, current.GetType()))!;

    internal static bool Same(object? current, object desired)
    {
        if (current == null) return false;
        var old = JsonNode.Parse(KubeJsonSerializer.Serialize(current, current.GetType()))!.AsObject();
        var next = JsonNode.Parse(KubeJsonSerializer.Serialize(desired, desired.GetType()))!.AsObject();
        if (old["conditions"] is JsonArray existing && next["conditions"] is JsonArray wanted)
        {
            if (wanted.Any(condition => !existing.Any(item => JsonNode.DeepEquals(item, condition)))) return false;
            old.Remove("conditions");
            next.Remove("conditions");
        }
        return JsonNode.DeepEquals(old, next);
    }
}
