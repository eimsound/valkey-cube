using System.Collections.Concurrent;
using ControllerRuntime.Client;
using ControllerRuntime.Handler;
using ControllerRuntime.Manager;
using ControllerRuntime.Predicate;
using ControllerRuntime.Reconcile;
using ControllerRuntime.Recorder;
using ControllerRuntime;
using KubeMachinery.Annotations;
using KubeMachinery.Schema;
using Microsoft.Extensions.Logging;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Metrics;
using ValkeyCube.Observation;
using ValkeyCube.Workloads;
using k8s.Models;
using static ValkeyCube.Controllers.Peripheral;

namespace ValkeyCube.Controllers;

[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyusers"], Verbs = ["get", "list", "watch", "patch"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyusers/status"], Verbs = ["patch"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyusers/finalizers"], Verbs = ["update"])]
public sealed class ValkeyUserReconciler(IKubeClient client, Scheme scheme, ILogger<ValkeyUserReconciler>? logger,
    IReader? apiReader, PeripheralOperationCoordinator? coordinator = null, IValkeyNodeProbe? probe = null,
    IEventRecorder? recorder = null,
    ValkeyOperatorMetrics? metrics = null, TimeProvider? clock = null) : IReconciler
{
    public ValkeyUserReconciler(IKubeClient client, Scheme scheme, ILogger<ValkeyUserReconciler>? logger = null)
        : this(client, scheme, logger, client) { }

    private readonly AclReloadRetry aclRetry = AclReloadRetry.For(client);
    private readonly ConcurrentDictionary<string, Lazy<Task<SyncOutcome>>> syncs = new();
    private readonly Dictionary<string, (DateTimeOffset RetryAt, int Applied)> verificationRetries = [];
    private const int VerificationDelay = 2;
    private DateTimeOffset Now => (clock ?? TimeProvider.System).GetUtcNow();
    private readonly IReader reader = apiReader ?? client;
    private const string Finalizer = "valkey.valkey-cube.io/user-finalizer";
    private readonly PeripheralOperationCoordinator operations = coordinator ??
        new(new(new(client, clock), new LiveValkeyExecutionTransport(apiReader ?? client)));

    public async Task<ReconcileResult> ReconcileAsync(ReconcileRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(scheme);
        logger?.LogDebug("Reconciling ValkeyUser {Key}", request.NamespacedName);
        var resource = await reader.ReadAsync<ValkeyUser>(request.NamespacedName, ct);
        if (resource?.Spec is not { } spec) return ReconcileResult.Empty;
        var meta = resource.Metadata;
        var ns = meta.NamespaceProperty;
        var uid = meta.Uid;
        var now = Now;
        bool deleting = meta.DeletionTimestamp != null;
        if (!ControllerUtil.ContainsFinalizer(resource, Finalizer))
            return deleting ? ReconcileResult.Empty : await client.FinalizerAsync(resource, Finalizer, ct);
        var status = Project<ValkeyUserStatusApplyConfiguration>(resource.Status);
        status.ObservedGeneration = meta.Generation;

        async Task<ReconcileResult> Publish(string reason, int? delay = null, bool degraded = false, string? message = null)
        {
            status.Conditions = Conditions(meta, resource.Status?.Conditions, now, reason, reason == "AclApplied", degraded, message);
            if (!Same(resource.Status, status))
            {
                await client.Status().ApplyAsync(ValkeyUserApplyConfiguration.Create(meta.Name, ns)
                    .WithUid(uid).WithResourceVersion(meta.ResourceVersion).WithStatus(status),
                    new ApplyOptions { FieldManager = FieldManagers.UserController, Force = true }, ct);
                if (degraded) recorder?.Event(resource, "Warning", reason, message ?? reason);
            }
            return delay.HasValue ? After(delay.Value) : ReconcileResult.Empty;
        }

        var target = await reader.ResolveAsync(ns, spec.TargetRef, ct);
        if (deleting && (target == null || target.Deleting || target.Uid != status.TargetUid))
            return await client.FinalizerAsync(resource, Finalizer, ct);
        if (target == null) return await Publish("AwaitingTarget", 5);
        if (AclUserSelection.Rejection(resource, target.Workload) is { } reason)
            return deleting ? await client.FinalizerAsync(resource, Finalizer, ct) : await Publish(reason, degraded: true);

        var selection = await AclUserSelection.ReadAsync(reader, target.Workload, ct);
        var winner = selection.Winners.GetValueOrDefault(spec.Username);
        // A previously bound duplicate can still have a finalizer from an older controller.
        if (deleting && winner != null) return await client.FinalizerAsync(resource, Finalizer, ct);
        if (!deleting && winner?.Metadata.Uid != uid) return await Publish("DuplicateUsername", 30, degraded: true);

        if (!deleting && winner!.Metadata.ResourceVersion != meta.ResourceVersion) return After(1);
        status.TargetUid = target.Uid;
        if (target.Paused) return await Publish("TargetPaused", deleting ? 10 : 20);
        if (target.Deleting) return await Publish("TargetNotReady", 5);
        var app = selection.Applications.SingleOrDefault(u => u.Spec.Username == spec.Username);
        if (!deleting && app == null) return await Publish("PasswordUnavailable", 5, true);
        var secret = await reader.ReadAsync<V1Secret>(new(ns, target.Workload.Names.Acl), ct);
        if (secret == null)
            return deleting ? await client.FinalizerAsync(resource, Finalizer, ct) : await Publish("TargetNotReady", 5);
        if (!target.OwnsAcl(secret)) return await Publish("ForeignAclSecret", 10, true);
        if (string.IsNullOrWhiteSpace(resource.Status?.TargetUid)) return await Publish("TargetBound", 1);

        if (Credentials(secret) is not { } credentials)
        {
            if (deleting && !await HasDataPodsAsync()) return await client.FinalizerAsync(resource, Finalizer, ct);
            return await Publish("InvalidAclSecret", 5, true);
        }
        var requestId = selection.RequestId(target.Workload, credentials);
        var outcome = deleting
            ? await SyncAsync(target, selection, secret, credentials, requestId, resource, ct)
            : await ShareAsync(requestId, () => SyncAsync(target, selection, secret, credentials, requestId, null, ct), ct);

        if (outcome.Reason == "Retry") return After(1);
        if (outcome.Reason == "TargetNotReady")
        {
            if (deleting && !await HasDataPodsAsync()) return await client.FinalizerAsync(resource, Finalizer, ct);
            return await Publish("TargetNotReady", 5);
        }
        if (deleting)
            return outcome.Reason == "AclApplied" ? await client.FinalizerAsync(resource, Finalizer, ct) : After(outcome.Delay);

        status.AppliedMembers = outcome.Applied;
        status.FailedMembers = outcome.Failed;
        if (outcome.Reason == "AclApplied") status.AppliedRevision = selection.Revision(target.Uid, app!);
        return await Publish(outcome.Reason, outcome.Delay, outcome.Degraded);

        async Task<bool> HasDataPodsAsync() => (await reader.ListAsync<V1Pod>(new() { Namespace = ns }, ct)).Any(p =>
        {
            if (PeripheralTarget.Label(p, WorkloadLabels.TargetUid) != target.Uid) return false;
            var tier = PeripheralTarget.Label(p, WorkloadLabels.Tier);
            // Legacy backup Jobs inherited target-uid. Ambiguous Pods still
            // fence deletion until we can verify revocation.
            if (tier == null && PeripheralTarget.Label(p, WorkloadLabels.Component) == "backup" &&
                !string.IsNullOrWhiteSpace(PeripheralTarget.Label(p, WorkloadLabels.BackupUid))) return false;
            return tier != "sentinel";
        });
    }

    private sealed record SyncOutcome(string Reason, int Delay, int? Applied = null, List<string>? Failed = null,
        bool Degraded = false);

    // Only share work in flight. Each caller still patches its own UID/resourceVersion.
    private async Task<SyncOutcome> ShareAsync(string id, Func<Task<SyncOutcome>> run, CancellationToken ct)
    {
        var candidate = new Lazy<Task<SyncOutcome>>(run);
        var work = syncs.GetOrAdd(id, candidate);
        if (work != candidate) return await work.Value.WaitAsync(ct);
        try { return await work.Value; }
        finally { syncs.TryRemove(id, out _); }
    }

    private async Task<SyncOutcome> SyncAsync(PeripheralTarget target, AclUserSelection selection, V1Secret secret,
        InternalCredentialBundle credentials, string requestId, ValkeyUser? deletion, CancellationToken ct)
    {
        var workload = target.Workload;
        var reference = new ValkeyTargetReference { Kind = workload.Names.Kind, Name = workload.Names.Name };
        var op = target.Operation;
        bool completed = op is { Kind: "AclSync", Phase: "Succeeded" } &&
            op.TargetUid == target.Uid && op.RequestUid == requestId;

        // A queued sibling can defer a repeat probe of the same stale projection.
        // Never cache a successful observation or use a timer as proof of convergence.
        if (deletion == null && completed && op!.Id is { } id)
        {
            lock (verificationRetries)
            {
                if (verificationRetries.TryGetValue(id, out var retry) && retry.RetryAt > Now)
                    return new("VerifyingAcl", VerificationDelay, retry.Applied);
                verificationRetries.Remove(id);
            }
        }

        var snapshot = await target.ObserveAsync(reader, probe, ct);
        var data = Data(snapshot);
        if (!data.Any(m => m.PodPresence == ObjectPresence.Present)) return new("TargetNotReady", 5);
        if (!await CurrentAsync(snapshot, secret.Metadata.ResourceVersion)) return new("Retry", 1);

        var drifted = data.Where(m => m.Live?.AclDrifted == true).ToArray();
        var unavailable = data.Where(m => m.Live == null).Select(m => m.Name).Order(StringComparer.Ordinal).ToArray();
        bool canAccept = CanAcceptLiveAcl(target, selection, requestId);
        SyncOutcome Missing(int delay) =>
            new("AclSyncPending", delay, data.Length - unavailable.Length, unavailable.Take(256).ToList(), true);

        if (deletion == null && drifted.Length == 0 && unavailable.Length == 0 && (completed || canAccept))
        {
            aclRetry.Verified(target.Uid);
            return new("AclApplied", 30, data.Length);
        }

        // A missing Pod is not ACL drift. Keep the user pending without
        // replacing the target's recovery checkpoint to reload healthy peers.
        if (deletion == null && drifted.Length == 0 && unavailable.Length > 0 &&
            (completed || canAccept || !selection.Applications.Any(a => !a.Spec.Enabled && a.Spec.DisconnectOnRevoke)))
            return Missing(5);

        var dispatchId = deletion == null ? requestId : $"{deletion.Metadata.Uid}:delete:{deletion.Metadata.ResourceVersion}";
        if (dispatchId.Length > 64) dispatchId = AclUserSelection.Hash(dispatchId);
        // A topology LOAD cannot stand in for CLIENT KILL. Keep deletion
        // and pending disconnects tied to their own acknowledged dispatch.
        var required = deletion != null || !canAccept ? dispatchId : null;
        int remaining = aclRetry.Remaining(snapshot, requestId, drifted, Now, required, unavailable);
        if (remaining > 0)
            return unavailable.Length == 0 ? new("VerifyingAcl", remaining, data.Length) : Missing(remaining);

        var result = await operations.ExecuteAclUserSyncAsync(snapshot, dispatchId, credentials, selection.Applications,
            deletion == null ? [] : [deletion.Spec!], ct);
        metrics?.RecordOperationExecution(workload.Names.Kind, "AclSync", result.Status);
        if (result.Status == ExecutionStatus.Succeeded ||
            result.Status == ExecutionStatus.Failed && unavailable.Length > 0 && result.Failed.SequenceEqual(unavailable))
            aclRetry.Loaded(target.Uid, requestId, dispatchId, drifted, Now, unavailable);
        if (result.Status != ExecutionStatus.Succeeded)
            return new("AclSyncPending", 5, result.Applied.Count == 0 && result.Failed.Count == 0 ? null : result.Applied.Count,
                result.Failed.Count == 0 ? null : result.Failed.Take(256).ToList(), result.Status == ExecutionStatus.Failed);

        var fresh = await reader.ResolveAsync(workload.Namespace, reference, ct);
        if (fresh?.Uid != target.Uid || fresh.Paused || fresh.Deleting) return new("Retry", 1);
        var verification = await fresh.ObserveAsync(reader, probe, ct);
        data = Data(verification);
        if (data.Length == 0 || data.Any(m => m.Live?.AclDrifted != false) ||
            !await CurrentAsync(verification, null))
        {
            if (deletion == null && verification.Operation is { Id: { } operationId, Phase: "Succeeded" } done &&
                done.RequestUid == requestId)
            {
                lock (verificationRetries)
                {
                    if (verificationRetries.Count >= 256) verificationRetries.Clear();
                    verificationRetries[operationId] = (Now.AddSeconds(VerificationDelay), result.Applied.Count);
                }
            }
            return new("VerifyingAcl", VerificationDelay, result.Applied.Count);
        }
        aclRetry.Verified(target.Uid);
        return new("AclApplied", 30, data.Length);

        // Observation resolves users and Secrets independently. Check both what it
        // probed and what is current after probing, including password-only rotations.
        async Task<bool> CurrentAsync(ExecutionSnapshot observed, string? expectedSecretVersion)
        {
            var artifacts = observed.Cluster?.Artifacts ?? observed.Sentinel!.Artifacts;
            if (!selection.Observed.SequenceEqual(artifacts.Users) ||
                expectedSecretVersion != null && artifacts.AclSecretResourceVersion != expectedSecretVersion) return false;
            var acl = await reader.ReadAsync<V1Secret>(new(workload.Namespace, workload.Names.Acl), ct);
            if (acl == null || !target.OwnsAcl(acl) || acl.Metadata.ResourceVersion != artifacts.AclSecretResourceVersion ||
                Credentials(acl) != credentials) return false;
            var latest = await AclUserSelection.ReadAsync(reader, workload, ct);
            if (!selection.Observed.SequenceEqual(latest.Observed) || latest.RequestId(workload, credentials) != requestId)
                return false;
            var root = await reader.ResolveAsync(workload.Namespace, reference, ct);
            return root?.Uid == target.Uid && root.Version == observed.Version;
        }
    }

    private static bool CanAcceptLiveAcl(PeripheralTarget target, AclUserSelection selection, string requestId)
    {
        var op = target.Operation;
        bool active = op is { Phase: not ("Succeeded" or "Failed") };
        if (op is { Kind: "AclSync" } && (active || op.Phase == "Failed" && op.RequestUid == requestId))
            return false;

        // Keep existing revisions during unrelated barriers. For a new revision,
        // GETUSER can prove matching permissions but cannot prove CLIENT KILL.
        foreach (var app in selection.Applications)
        {
            if (!active && (app.Spec.Enabled || !app.Spec.DisconnectOnRevoke)) continue;
            var applied = selection.Winners[app.Spec.Username].Status?.AppliedRevision;
            if (applied != selection.Revision(target.Uid, app)) return false;
        }
        return true;
    }

    private static ObservedMember[] Data(ExecutionSnapshot snapshot) =>
        (snapshot.Cluster is { } c ? c.Shards.SelectMany(s => s.Members).Concat(c.Readers) :
            snapshot.Sentinel!.Core.Concat(snapshot.Sentinel.Readers))
        .Where(m => !m.PodTerminating).ToArray();

    private IEnumerable<ReconcileRequest> Map(V1ObjectMeta meta, string? kind, CancellationToken ct) =>
        string.IsNullOrWhiteSpace(meta.Name) ? [] :
        client.ListAsync<ValkeyUser>(new() { Namespace = meta.NamespaceProperty }, ct).GetAwaiter().GetResult()
            .Where(u => kind == null ? u.Spec?.PasswordSecretRef?.Name == meta.Name :
                u.Spec?.TargetRef?.Kind == kind && u.Spec.TargetRef.Name == meta.Name)
            .Select(u => new ReconcileRequest(meta.NamespaceProperty, u.Metadata.Name));

    // Ignore status echoes in both directions. Deletion starts with an
    // update at the same generation and must still drive the finalizer.
    internal static PredicateFuncs<T> InputChanges<T>() where T : k8s.IKubernetesObject<V1ObjectMeta> => new()
    {
        UpdateFunc = e => e.ObjectOld.Metadata.Uid != e.ObjectNew.Metadata.Uid ||
            e.ObjectOld.Metadata.Generation != e.ObjectNew.Metadata.Generation ||
            e.ObjectOld.Metadata.DeletionTimestamp != e.ObjectNew.Metadata.DeletionTimestamp
    };

    public void SetupWithManager(IManager mgr) => Ctrl.NewControllerManagedBy(mgr)
        .For<ValkeyUser>(InputChanges<ValkeyUser>()).Named("valkeyuser")
        .Watches<V1Secret>(new EnqueueRequestsFromMapFunc<V1Secret>((s, ct) => Map(s.Metadata, null, ct)))
        .Watches<ValkeyCluster>(new EnqueueRequestsFromMapFunc<ValkeyCluster>((c, ct) => Map(c.Metadata, ValkeyTargetKinds.ValkeyCluster, ct)),
            InputChanges<ValkeyCluster>())
        .Watches<ValkeySentinel>(new EnqueueRequestsFromMapFunc<ValkeySentinel>((s, ct) => Map(s.Metadata, ValkeyTargetKinds.ValkeySentinel, ct)),
            InputChanges<ValkeySentinel>())
        .Complete(this);
}
