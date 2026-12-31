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
public sealed partial class ValkeyUserReconciler(IKubeClient client, Scheme scheme, ILogger<ValkeyUserReconciler>? logger,
    IReader? apiReader, PeripheralOperationCoordinator? coordinator = null, IValkeyNodeProbe? probe = null,
    IEventRecorder? recorder = null,
    ValkeyOperatorMetrics? metrics = null, TimeProvider? clock = null) : IReconciler
{
    public ValkeyUserReconciler(IKubeClient client, Scheme scheme, ILogger<ValkeyUserReconciler>? logger = null)
        : this(client, scheme, logger, client) { }

    private readonly AclReloadRetry aclRetry = AclReloadRetry.For(client);
    private readonly ConcurrentDictionary<string, Lazy<Task<SyncOutcome>>> syncs = new();
    private readonly Dictionary<string, (DateTimeOffset ObservedAt, int Applied)> verificationRetries = [];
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
        PrepareDenials(resource, status);
        status.ObservedGeneration = meta.Generation;

        Task SaveStatus() =>
            client.Status().ApplyAsync(ValkeyUserApplyConfiguration.Create(meta.Name, ns)
                .WithUid(uid).WithResourceVersion(resource.Metadata.ResourceVersion).WithStatus(status),
                new ApplyOptions { FieldManager = FieldManagers.UserController, Force = true }, ct);

        // Only continue from the status we just committed. The next write
        // (including finalizer removal) must use its new resourceVersion.
        async Task<bool> Checkpoint()
        {
            if (Same(resource.Status, status)) return true;
            await SaveStatus();
            var updated = await reader.ReadAsync<ValkeyUser>(request.NamespacedName, ct);
            if (updated?.Metadata.Uid != uid || updated.Metadata.Generation != meta.Generation ||
                updated.Metadata.DeletionTimestamp != meta.DeletionTimestamp || !Same(updated.Status, status)) return false;
            resource = updated;
            return true;
        }

        if (status.PendingDenials is { Count: > 0 } pending)
        {
            await DeliverDenialsAsync(resource, status, pending.ToArray(), ct);
            if (!await Checkpoint()) return After(1);
        }

        async Task<ReconcileResult> FinalizeUser() => status.PendingDenials != null
            ? After(2) : await client.FinalizerAsync(resource, Finalizer, ct);

        async Task<ReconcileResult> Publish(string reason, int? delay = null, bool degraded = false, string? message = null)
        {
            status.Conditions = Conditions(meta, resource.Status?.Conditions, now, reason, reason == "AclApplied", degraded, message);
            if (!Same(resource.Status, status))
            {
                await SaveStatus();
                if (degraded) recorder?.Event(resource, "Warning", reason, message ?? reason);
            }
            if (status.PendingDenials != null) return After(2);
            return delay.HasValue ? After(delay.Value) : ReconcileResult.Empty;
        }

        var target = await reader.ResolveAsync(ns, spec.TargetRef, ct);
        if (deleting && (target == null || target.Deleting || target.Uid != status.TargetUid))
            return await FinalizeUser();
        if (target == null) return await Publish("AwaitingTarget", 5);
        if (AclUserSelection.Rejection(resource, target.Workload) is { } reason)
            return deleting ? await FinalizeUser() : await Publish(reason, degraded: true);

        var selection = await AclUserSelection.ReadAsync(reader, target.Workload, ct);
        var winner = selection.Winners.GetValueOrDefault(spec.Username);
        // A previously bound duplicate can still have a finalizer from an older controller.
        if (deleting && winner != null) return await FinalizeUser();
        if (!deleting && winner?.Metadata.Uid != uid) return await Publish("DuplicateUsername", 30, degraded: true);

        if (!deleting && winner!.Metadata.ResourceVersion != resource.Metadata.ResourceVersion) return After(1);
        status.TargetUid = target.Uid;
        if (target.Operation is { Kind: "ColdRestart", Phase: not "Succeeded" })
            return await Publish("ColdRestartInProgress", 5);
        if (target.Paused) return await Publish("TargetPaused", deleting ? 10 : 20);
        if (target.Deleting) return await Publish("TargetNotReady", 5);
        var app = selection.Applications.SingleOrDefault(u => u.Spec.Username == spec.Username);
        if (!deleting && app == null) return await Publish("PasswordUnavailable", 5, true);
        var secret = await reader.ReadAsync<V1Secret>(new(ns, target.Workload.Names.Acl), ct);
        if (secret == null)
            return deleting && !await HasDataPodsAsync() ? await FinalizeUser() :
                await Publish("TargetNotReady", 5);
        if (!target.OwnsAcl(secret)) return await Publish("ForeignAclSecret", 10, true);
        if (string.IsNullOrWhiteSpace(resource.Status?.TargetUid)) return await Publish("TargetBound", 1);

        if (Credentials(secret) is not { } credentials)
        {
            if (deleting && !await HasDataPodsAsync()) return await FinalizeUser();
            return await Publish("InvalidAclSecret", 5, true);
        }
        var requestId = selection.RequestId(target.Workload, credentials);
        var outcome = deleting
            ? await SyncAsync(target, selection, secret, credentials, requestId, resource, ct)
            : await ShareAsync(requestId, () => SyncAsync(target, selection, secret, credentials, requestId, null, ct), ct);

        if (outcome.Reason == "Retry") return After(outcome.Delay);
        if (outcome.Reason == "TargetNotReady")
        {
            if (deleting && !await HasDataPodsAsync()) return await FinalizeUser();
            return await Publish("TargetNotReady", 5);
        }
        // Share observations, never delivery. Each reconciled key owns its
        // outbox and can acknowledge only its own userVersion.
        var added = EnqueueDenials(status, outcome.Confirmed);
        if (added.Count > 0)
        {
            if (!await Checkpoint()) return After(1);
            await DeliverDenialsAsync(resource, status, added, ct);
        }
        if (deleting)
        {
            if (outcome.Reason == "AclApplied" && status.PendingDenials == null)
                return await Checkpoint() ? await FinalizeUser() : After(1);
            if (!Same(resource.Status, status)) await SaveStatus();
            return After(status.PendingDenials == null ? outcome.Delay : 2);
        }

        status.AppliedMembers = outcome.Applied;
        status.FailedMembers = outcome.Failed;
        if (outcome.Reason == "AclApplied" && status.PendingDenials != null)
            return await Publish("AclEventPending", 2);
        if (outcome.Reason == "AclApplied") status.AppliedRevision = selection.Revision(target.Uid, app!);
        return await Publish(outcome.Reason, outcome.Delay, outcome.Degraded);

        async Task<bool> HasDataPodsAsync() => (await reader.ListAsync<V1Pod>(new()
        {
            Namespace = ns,
            LabelSelectorObject = new() { MatchLabels = new Dictionary<string, string> { [WorkloadLabels.TargetUid] = target.Uid } }
        }, ct)).Any(p =>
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
        bool Degraded = false, DenialEvidence[]? Confirmed = null);

    // Only share work in flight. Each caller still patches its own UID/resourceVersion.
    private async Task<SyncOutcome> ShareAsync(string id, Func<Task<SyncOutcome>> run, CancellationToken ct)
    {
        var candidate = new Lazy<Task<SyncOutcome>>(run);
        var work = syncs.GetOrAdd(id, candidate);
        if (work != candidate) return await work.Value.WaitAsync(ct);
        try { return await work.Value; }
        finally { syncs.TryRemove(id, out _); }
    }

    // GETUSER cannot prove that CLIENT KILL succeeded. Retain only acknowledgements
    // followed by a clean observation of the same processes. A recovery checkpoint
    // can replace the failed ACL operation while the unavailable peers are pending.
    private readonly record struct Peer(string Name, string? PodUid, string? RunId, string? Digest)
    {
        internal static Peer From(ObservedMember m) => new(m.Name, m.PodUid, m.Live?.RunId, m.Live?.AclDigest);
    }

    private sealed record Disconnects(string Request, HashSet<Peer> Peers)
    {
        // Several deleting users can share the desired file but require independent kills.
        internal readonly Dictionary<string, string> Operations = [];
    }

    private readonly Dictionary<string, Disconnects> disconnects = [];

    private (bool Disabled, bool Deleted) CheckAndInvalidateDisconnects(ExecutionSnapshot snapshot, string request,
        string dispatch, ObservedMember[] data)
    {
        var uid = snapshot.Target.Uid;
        lock (disconnects)
        {
            if (!disconnects.TryGetValue(uid, out var previous)) return default;
            var op = snapshot.Operation;
            bool known = op?.Kind != "AclSync" || op.TargetUid == uid && op.Phase is "Failed" or "Succeeded" &&
                op.RequestUid != null && previous.Operations.TryGetValue(op.RequestUid, out var id) && id == op.Id;
            if (known && previous.Request == request && data.All(m => m.Live?.AclDrifted != true) &&
                previous.Peers.SetEquals(data.Select(Peer.From)))
                // A verified deletion dispatch also covers all disabled winners.
                // Each deleted user still needs its own acknowledgement.
                return (true, previous.Operations.ContainsKey(dispatch));
            disconnects.Remove(uid);
            return default;
        }
    }

    private void RecordDisconnect(string uid, string request, string dispatch, string operation, ObservedMember[] data)
    {
        var peers = data.Select(Peer.From).ToHashSet();
        lock (disconnects)
        {
            if (!disconnects.TryGetValue(uid, out var previous) || previous.Request != request ||
                !previous.Peers.SetEquals(peers))
            {
                if (disconnects.Count >= 256) disconnects.Remove(disconnects.Keys.First());
                disconnects[uid] = previous = new(request, peers);
            }
            if (previous.Operations.Count >= 256) previous.Operations.Remove(previous.Operations.Keys.First());
            previous.Operations[dispatch] = operation;
        }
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
                if (verificationRetries.TryGetValue(id, out var retry) &&
                    (Now - retry.ObservedAt).TotalSeconds is >= 0 and < VerificationDelay)
                    return new("VerifyingAcl", VerificationDelay, retry.Applied);
                verificationRetries.Remove(id);
            }
        }

        var snapshot = await target.ObserveAsync(reader, probe, operations.ObservationOptions, ct);
        var data = Data(snapshot);
        if (!data.Any(m => m.PodPresence == ObjectPresence.Present)) return new("TargetNotReady", 5);
        if (!await CurrentAsync(snapshot, secret.Metadata.ResourceVersion)) return new("Retry", 1);

        var drifted = data.Where(m => m.Live?.AclDrifted == true).ToArray();
        var unavailable = data.Where(m => m.Live == null).Select(m => m.Name).Order(StringComparer.Ordinal).ToArray();
        var dispatchId = deletion == null ? requestId : $"{deletion.Metadata.Uid}:delete:{DenialVersion(deletion)}";
        if (dispatchId.Length > 64) dispatchId = AclUserSelection.Hash(dispatchId);
        bool Unapplied(ApplicationUser app) =>
            selection.Winners[app.Spec.Username].Status?.AppliedRevision != selection.Revision(target.Uid, app);
        var disabled = selection.Applications.Where(a => !a.Spec.Enabled && a.Spec.DisconnectOnRevoke).ToArray();
        // A drift repair can load the right ACL and then fail to kill sessions.
        // Any sibling may have dispatched that repair and reported its failures.
        bool retryKill = disabled.Length > 0 && selection.Applications.Any(app =>
            selection.Winners[app.Spec.Username].Status?.FailedMembers?.Any(name =>
                snapshot.Members.GetValueOrDefault(name) is { PodTerminating: false, Live: not null }) == true);
        bool deleteKill = deletion?.Spec?.DisconnectOnRevoke == true;
        bool pending = deleteKill || disabled.Any(Unapplied) || retryKill;
        var acknowledged = CheckAndInvalidateDisconnects(snapshot, requestId, dispatchId, data);
        bool active = op is { Phase: not ("Succeeded" or "Failed") };
        bool retryAcl = op is { Kind: "AclSync" } && (active || op.Phase == "Failed" && op.RequestUid == requestId);
        bool canAccept = !pending && !retryAcl && (!active || !selection.Applications.Any(Unapplied));
        int matching = data.Length - unavailable.Length - drifted.Length;
        SyncOutcome Missing(int delay, int? confirmed = null) =>
            new("AclSyncPending", delay, confirmed ?? matching, unavailable.Take(256).ToList(), true);

        if (drifted.Length == 0 && unavailable.Length == 0 &&
            (deletion == null ? canAccept || acknowledged.Disabled && op is { Kind: "AclSync", Phase: "Succeeded" }
                : acknowledged.Deleted))
        {
            // A sibling or the topology controller may have loaded the file.
            aclRetry.Verified(target.Uid);
            return new("AclApplied", 30, data.Length, Confirmed: Evidence(data, secret.Metadata.ResourceVersion));
        }

        // A stale operation is not a pending revoke. Leave the recovery checkpoint
        // alone, keep reporting unavailable members and never finalize on a subset.
        if (unavailable.Length > 0 && drifted.Length == 0 &&
            (!pending || (deleteKill ? acknowledged.Deleted : acknowledged.Disabled) || unavailable.Length == data.Length))
        {
            aclRetry.Verified(target.Uid);
            return Missing(5);
        }

        // A new deletion needs its own KILL even when a sibling just loaded the
        // file. Only a new LOAD starts another round of disabled-user kills.
        var window = drifted.Length == 0 ? default :
            aclRetry.RetryWindow(snapshot, requestId, drifted, Now, deleteKill ? dispatchId : null, unavailable);
        SyncOutcome Waiting() => unavailable.Length == 0
            ? new("VerifyingAcl", window.Remaining, matching) : Missing(window.Remaining);
        if (window.Remaining > 0 && (!deleteKill || window.DeletionDispatched) &&
            (disabled.Length == 0 || window.DisabledDispatched)) return Waiting();

        var mode = AclSyncMode.DisconnectOnly;
        if (drifted.Length > 0 && window.Remaining == 0) mode = AclSyncMode.Reload;
        else if (deletion != null && (window.DisabledDispatched || acknowledged.Disabled))
            mode = AclSyncMode.DisconnectDeletedOnly;
        var result = await operations.ExecuteAclUserSyncAsync(snapshot, dispatchId, credentials, selection.Applications,
            deletion == null ? [] : [deletion.Spec!], ct, mode);
        metrics?.RecordOperationExecution(workload.Names.Kind, "AclSync", result.Status);
        foreach (var action in result.Disconnects)
        {
            var user = deletion?.Spec?.Username == action.Username ? deletion : selection.Winners[action.Username];
            if (action.Killed > 0 || action.ConfirmedAbsent)
                recorder?.Event(user, "Normal", action.ConfirmedAbsent ? "AclSessionsAbsent" : "AclSessionsKilled",
                    $"member={action.Member} confirmedAt={action.At:O} killed={action.Killed} userVersion={DenialVersion(user)}");
        }
        bool partial = result.Status == ExecutionStatus.Failed && unavailable.Length > 0 &&
            result.Failed.SequenceEqual(unavailable) && result.Applied.Count == data.Length - unavailable.Length;
        if (result.Status != ExecutionStatus.Succeeded && !partial)
        {
            if (result.Status == ExecutionStatus.AmbiguousOutcomeAwaitingObservation && disabled.Length > 0)
            {
                var unconfirmed = data.Select(m => m.Name).Except(result.Applied).Order(StringComparer.Ordinal);
                return new("AclSyncPending", 5, result.Applied.Count, unconfirmed.Take(256).ToList(), true);
            }
            // A barrier or a lost CAS gives no new evidence about a failed disconnect.
            if (retryKill && result.Failed.Count == 0) return new("Retry", 5);
            if (unavailable.Length > 0 && result.Failed.Count == 0) return Missing(5);
            return new("AclSyncPending", 5, result.Applied.Count == 0 && result.Failed.Count == 0 ? null : result.Applied.Count,
                result.Failed.Count == 0 ? null : result.Failed.Take(256).ToList(), result.Status == ExecutionStatus.Failed);
        }

        if (window.Remaining > 0)
        {
            // These kills ran against stale grants. New sessions can still
            // authenticate until a later LOAD, so never acknowledge them.
            aclRetry.Disconnected(snapshot, requestId, dispatchId);
            return Waiting();
        }
        if (mode == AclSyncMode.Reload)
            aclRetry.Loaded(target.Uid, requestId, dispatchId, drifted, Now, unavailable);

        var fresh = await reader.ResolveAsync(workload.Namespace, reference, ct);
        if (fresh?.Uid != target.Uid || fresh.Paused || fresh.Deleting) return new("Retry", 1);
        var verification = await fresh.ObserveAsync(reader, probe, operations.ObservationOptions, ct);
        var verified = Data(verification);
        static (string, string?, string?) Process(ObservedMember m) => (m.Name, m.PodUid, m.Live?.RunId);
        bool current = await CurrentAsync(verification, null);
        var confirmed = verified.Where(m => current && m.Live?.AclDrifted == false &&
            snapshot.Members.TryGetValue(m.Name, out var prior) && Process(prior) == Process(m)).ToArray();
        var version = (verification.Cluster?.Artifacts ?? verification.Sentinel!.Artifacts).AclSecretResourceVersion;
        var evidence = Evidence(confirmed, version!);
        bool clean = current && verified.Length > 0 && verified.All(m => m.Live?.AclDrifted != true) &&
            (!pending || data.Select(Process).ToHashSet().SetEquals(verified.Select(Process)));
        if (pending && clean && result.OperationId is { } dispatched)
            RecordDisconnect(target.Uid, requestId, dispatchId, dispatched, verified);
        if (partial)
        {
            if (clean) aclRetry.Verified(target.Uid);
            return Missing(5, confirmed.Length) with { Confirmed = evidence };
        }
        if (!clean || confirmed.Length != verified.Length)
        {
            if (deletion == null && verification.Operation is { Id: { } operationId, Phase: "Succeeded" } done &&
                done.RequestUid == requestId)
            {
                lock (verificationRetries)
                {
                    if (verificationRetries.Count >= 256) verificationRetries.Clear();
                    verificationRetries[operationId] = (Now, confirmed.Length);
                }
            }
            return new("VerifyingAcl", VerificationDelay, confirmed.Length, Confirmed: evidence);
        }
        aclRetry.Verified(target.Uid);
        return new("AclApplied", 30, verified.Length, Confirmed: evidence);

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
