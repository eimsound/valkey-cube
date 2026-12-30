using System.Text;
using ControllerRuntime.Client;
using ControllerRuntime.Reconcile;
using k8s;
using k8s.Models;
using KubeMachinery.Meta;
using KubeMachinery.Schema;
using Microsoft.Extensions.Logging;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Workloads;

namespace ValkeyCube.Controllers;

internal sealed partial class TopologyReconciler<T>
{
    private async Task<TObject?> ReadAsync<TObject>(WorkloadTarget target, string name, CancellationToken ct)
        where TObject : class, IKubernetesObject<V1ObjectMeta>
    {
        try { return await reader.GetAsync<TObject>(new(target.Namespace, name), ct); }
        catch (Exception ex) when (KubeErrorHelper.IsNotFound(ex)) { return null; }
    }

    private static string? Annotation(IKubernetesObject<V1ObjectMeta> obj, string key) =>
        obj.Metadata.Annotations?.TryGetValue(WorkloadLabels.Prefix + key, out var value) == true ? value : null;

    private async Task<List<ApplicationUser>> ResolveUsersAsync(WorkloadTarget target, CancellationToken ct)
    {
        var users = await reader.ListAsync<ValkeyUser>(new() { Namespace = target.Namespace }, ct);
        var result = new List<ApplicationUser>();
        var utf8 = new UTF8Encoding(false, true);
        foreach (var user in users.OrderBy(u => u.Metadata.Name, StringComparer.Ordinal))
        {
            if (user.Metadata.DeletionTimestamp != null || user.Spec is not { } spec ||
                spec.TargetRef.Kind != Kind || spec.TargetRef.Name != target.Names.Name ||
                user.Status?.TargetUid is { } uid && uid != target.Uid) continue;
            var reference = spec.PasswordSecretRef;
            var secret = await ReadAsync<V1Secret>(target, reference.Name, ct);
            if (secret?.Data?.TryGetValue(reference.Key, out var bytes) != true || bytes is not { Length: > 0 }) continue;
            try { result.Add(new(spec, utf8.GetString(bytes))); }
            catch (DecoderFallbackException) { /* DP4 reports unavailable passwords. */ }
        }
        return result;
    }

    private async Task RotateAsync(T resource, V1Secret secret, InternalCredentialBundle credentials, string? token, CancellationToken ct)
    {
        // Keep the token outside the projected file manager's SSA field set.
        var patch = new MergeFromPatch(secret, optimisticLock: true);
        foreach (var (key, value) in credentials.ToSecretData()) secret.Data[key] = value;
        if (token != null)
        {
            secret.Metadata.Annotations ??= new Dictionary<string, string>();
            secret.Metadata.Annotations[WorkloadLabels.Prefix + "operator-rotation-token"] = token;
        }
        else secret.Data.Remove(InternalUsers.Operator + "-secondary");
        await client.PatchAsync(secret, patch, cancellationToken: ct);
        if (token != null)
            recorder?.Event(resource, "Normal", "OperatorCredentialRotationStarted", "Both operator passwords are available");
        else recorder?.Event(resource, "Normal", "OperatorCredentialRotationCompleted", "All desired members accepted the new operator password");
    }

    private async Task<ReconcileResult> CredentialErrorAsync(T resource, string reason, string message, CancellationToken ct)
    {
        recorder?.Event(resource, "Warning", reason, message);
        await PublishAsync(resource, null, "Degraded", reason, message, [], null, Active(Operation(resource)), ct);
        return After(10);
    }

    private async Task<List<string>> ProjectEcosystemAsync(T resource, WorkloadTarget target, CancellationToken ct)
    {
        var projector = new EcosystemProjector(client, mapper);
        var warnings = new List<string>();
        void Check(EcosystemProjectionStatus status, string missing, string foreign)
        {
            if (status is not (EcosystemProjectionStatus.CrdNotInstalled or EcosystemProjectionStatus.ForeignOwner)) return;
            var reason = status == EcosystemProjectionStatus.CrdNotInstalled ? missing : foreign;
            warnings.Add(reason);
            recorder?.Event(resource, "Warning", reason, $"Ecosystem projection {reason} ({status})");
        }
        var certificate = await projector.ProjectCertificateAsync(target, ct);
        var monitor = await projector.ProjectServiceMonitorAsync(target, ct);
        if (target.Tls is { Enabled: true, IssuerRef: not null })
            Check(certificate, "CertManagerUnavailable", "ForeignCertificateOwner");
        if (target.Metrics is { Enabled: true, ServiceMonitor.Enabled: true })
            Check(monitor, "ServiceMonitorUnavailable", "ForeignServiceMonitorOwner");
        return warnings;
    }

    private async Task<ReconcileResult> FinalizeAsync(T resource, ReconcileRequest request, CancellationToken ct)
    {
        if (!ControllerUtil.ContainsFinalizer(resource, Finalizer))
        {
            Forget(request);
            return ReconcileResult.Empty;
        }
        var target = Target(resource);
        try { await PublishAsync(resource, null, "Terminating", "Deleting", "Removing owned workloads", [], null, false, ct); }
        catch (Exception e) when (KubeErrorHelper.IsNotFound(e) || KubeErrorHelper.IsConflict(e))
        {
            logger?.LogDebug("Termination status unavailable for {Key}", request.NamespacedName);
        }

        var options = new ListOptions
        {
            Namespace = target.Namespace,
            LabelSelectorObject = new() { MatchLabels = WorkloadLabels.Selector(target) }
        };
        bool Owned(V1ObjectMeta meta) => meta.OwnerReferences?.Any(r => r.Controller == true && r.Uid == target.Uid) == true;
        async Task Delete<TObject>(TObject obj) where TObject : class, IKubernetesObject<V1ObjectMeta>
        {
            if (obj.Metadata.DeletionTimestamp != null) return;
            ArgumentException.ThrowIfNullOrWhiteSpace(obj.Metadata.Uid);
            try { await client.DeleteAsync(obj, new() { PreconditionsUid = obj.Metadata.Uid }, ct); }
            catch (Exception e) when (KubeErrorHelper.IsNotFound(e)) { }
        }
        async Task<bool> Sweep<TObject>() where TObject : class, IKubernetesObject<V1ObjectMeta>
        {
            bool found = false;
            foreach (var obj in await reader.ListAsync<TObject>(options, ct))
            {
                if (!Owned(obj.Metadata)) continue;
                found = true;
                await Delete(obj);
            }
            return found;
        }
        async Task Optional(GroupVersionKind gvk, string name)
        {
            if (mapper == null || await mapper.TryMapAsync(gvk, ct) == null) return;
            try
            {
                var obj = await reader.GetAsync(new(target.Namespace, name), new UnstructuredObject { GroupVersionKind = gvk }, ct);
                if (Owned(obj.Metadata)) await Delete(obj);
            }
            catch (Exception e) when (KubeErrorHelper.IsNotFound(e)) { }
        }

        bool pods = await Sweep<V1Pod>();
        await Sweep<V1Service>();
        await Sweep<V1PodDisruptionBudget>();
        await Sweep<V1ConfigMap>();
        await Sweep<V1Secret>();
        await Optional(EcosystemProjector.Certificate, target.Names.Certificate);
        await Optional(EcosystemProjector.ServiceMonitor, target.Names.ServiceMonitor);
        if (pods) return After(2);

        foreach (var pvc in await reader.ListAsync<V1PersistentVolumeClaim>(options, ct))
        {
            var meta = pvc.Metadata;
            if (!meta.Labels.TryGetValue(WorkloadLabels.Tier, out var value) ||
                !Enum.TryParse<MemberTier>(value, true, out var tier) || !Enum.IsDefined(tier)) continue;
            var result = await PvcRetentionGuard.DeletePvcIfPolicyAllowsAsync(client, target.Namespace, meta.Name,
                meta.Uid, target.Storage(tier).RetentionPolicy, PvcCleanupReason.Deleted, ct);
            if (result == PvcCleanupResult.UidMismatch) return After(2);
        }
        Forget(request);
        try
        {
            var latest = await reader.GetAsync<T>(request.NamespacedName, ct);
            if (latest.Metadata.Uid != target.Uid) return ReconcileResult.Empty;
            var patch = new MergeFromPatch(latest, optimisticLock: true);
            if (ControllerUtil.RemoveFinalizer(latest, Finalizer))
                await client.PatchAsync(latest, patch, cancellationToken: ct);
        }
        catch (Exception e) when (KubeErrorHelper.IsNotFound(e)) { }
        return ReconcileResult.Empty;
    }
}
