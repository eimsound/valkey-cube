using System.Text.Json;
using ControllerRuntime.Client;
using ControllerRuntime.Handler;
using ControllerRuntime.Manager;
using ControllerRuntime.Reconcile;
using ControllerRuntime.Recorder;
using ControllerRuntime;
using KubeMachinery.Annotations;
using KubeMachinery.Meta;
using KubeMachinery.Schema;
using Microsoft.Extensions.Logging;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Metrics;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Storage;
using ValkeyCube.Workloads;
using k8s.Models;
using static ValkeyCube.Controllers.LiveBackupArtifactStore;
using static ValkeyCube.Controllers.Peripheral;
using static ValkeyCube.Controllers.PeripheralTarget;

namespace ValkeyCube.Controllers;

[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyrestores"], Verbs = ["get", "list", "watch", "patch"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyrestores/status"], Verbs = ["patch"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyrestores/finalizers"], Verbs = ["update"])]
public sealed class ValkeyRestoreReconciler(IKubeClient client, Scheme scheme, ILogger<ValkeyRestoreReconciler>? logger,
    IReader? apiReader, PeripheralOperationCoordinator? coordinator = null, IValkeyNodeProbe? probe = null,
    IBackupArtifactStore? artifactStore = null, IEventRecorder? recorder = null,
    ValkeyOperatorMetrics? metrics = null, TimeProvider? clock = null, string? toolImage = null) : IReconciler
{
    public ValkeyRestoreReconciler(IKubeClient client, Scheme scheme, ILogger<ValkeyRestoreReconciler>? logger = null)
        : this(client, scheme, logger, client) { }

    private readonly IReader reader = apiReader ?? client;
    private const string Finalizer = "valkey.valkey-cube.io/restore-finalizer";
    private readonly PeripheralOperationCoordinator operations = coordinator ??
        new(new(new(client, clock), new LiveValkeyExecutionTransport(apiReader ?? client)));
    private readonly IBackupArtifactStore artifacts = artifactStore ?? new LiveBackupArtifactStore(apiReader ?? client);

    public async Task<ReconcileResult> ReconcileAsync(ReconcileRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(scheme);
        logger?.LogDebug("Reconciling ValkeyRestore {Key}", request.NamespacedName);
        var resource = await reader.ReadAsync<ValkeyRestore>(request.NamespacedName, ct);
        if (resource?.Spec is not { } spec) return ReconcileResult.Empty;
        var meta = resource.Metadata;
        var ns = meta.NamespaceProperty;
        var uid = meta.Uid;
        var now = (clock ?? TimeProvider.System).GetUtcNow();
        bool deleting = meta.DeletionTimestamp != null;
        if (!ControllerUtil.ContainsFinalizer(resource, Finalizer))
            return deleting ? ReconcileResult.Empty : await client.FinalizerAsync(resource, Finalizer, ct);
        var status = Project<ValkeyRestoreStatusApplyConfiguration>(resource.Status);
        status.ObservedGeneration = meta.Generation;

        if (!deleting && status.Phase is "Succeeded" or "Failed") return ReconcileResult.Empty;
        var target = await reader.ResolveAsync(ns, spec.TargetRef, ct);

        async Task<bool> Abort(string reason)
        {
            if (target == null || target.Uid != status.TargetUid || !target.Holds("Restore", uid)) return true;
            var observed = await target.ObserveAsync(reader, probe, operations.ObservationOptions, ct);
            return await operations.AbortRestoreBarrierAsync(observed, uid, reason, ct) == ExecutionStatus.Succeeded;
        }

        if (deleting)
            return await Abort("ValkeyRestore deleted") ? await client.FinalizerAsync(resource, Finalizer, ct) : After(2);

        async Task<ReconcileResult> Publish(string phase, string reason, int delay = 2, string? message = null)
        {
            bool degraded = phase == "Failed";
            if (degraded && !await Abort(message ?? reason)) return After(2);
            status.Phase = phase;
            if (phase is "Succeeded" or "Failed") status.CompletedAt ??= (clock ?? TimeProvider.System).GetUtcNow().UtcDateTime;
            status.Conditions = Conditions(meta, resource.Status?.Conditions, now, reason, phase == "Succeeded", degraded, message);
            if (!Same(resource.Status, status))
            {
                await client.Status().ApplyAsync(ValkeyRestoreApplyConfiguration.Create(meta.Name, ns)
                    .WithUid(uid).WithResourceVersion(meta.ResourceVersion).WithStatus(status),
                    new ApplyOptions { FieldManager = FieldManagers.RestoreController, Force = true }, ct);
                if (degraded) recorder?.Event(resource, "Warning", reason, message ?? reason);
            }
            if (phase == "Succeeded") recorder?.Event(resource, "Normal", "RestoreSucceeded", "Cold restore completed");
            return status.CompletedAt != null ? ReconcileResult.Empty : After(delay);
        }

        if (target == null) return await Publish("Pending", "AwaitingTarget", 5);
        if (status.TargetUid != null && status.TargetUid != target.Uid) return await Publish("Failed", "TargetUidMismatch");
        status.TargetUid = target.Uid;
        if (target.Completed == uid) return await Publish("Succeeded", "RestoreSucceeded");
        if ((status.StartedAt ?? meta.CreationTimestamp) is { } started && now - Utc(started) >= TimeSpan.FromHours(1))
        {
            if (target.Holds("Restore", uid))
            {
                var selector = new ListOptions
                {
                    Namespace = ns,
                    LabelSelectorObject = new() { MatchLabels = WorkloadLabels.Selector(target.Workload) }
                };
                if ((await reader.ListAsync<V1Pod>(selector, ct)).Count != 0 ||
                    (await reader.ListAsync<V1PersistentVolumeClaim>(selector, ct)).Count != 0)
                    return await Publish("Staging", "RestoreDeadlineExceeded", 30,
                        "Recovery required. Inspect partially restored volumes before releasing the barrier.");
            }
            return await Publish("Failed", "RestoreDeadlineExceeded");
        }
        if (target.Paused) return await Publish("Pending", "TargetPaused", 20);
        var workload = target.Workload;
        if ((workload.Cluster?.Bootstrap ?? workload.Sentinel?.Bootstrap)?.RestoreName != meta.Name)
            return await Publish("Failed", "TargetNotBoundToRestore");
        if (target.Completed != null || target.Phase == "Ready" || target.Deleting)
            return await Publish("Failed", "TargetAlreadyInitialized");

        ValkeyS3DestinationSpec s3;
        string? prefix;
        string? expected = spec.ExpectedManifestSha256;
        string? sourceTarget = null;
        int? sourceShardCount = null;
        if (spec.BackupName != null)
        {
            var backup = await reader.ReadAsync<ValkeyBackup>(new(ns, spec.BackupName), ct);
            if (backup == null) return await Publish("Pending", "AwaitingSourceBackup", 5);
            if (status.SourceBackupUid != null && status.SourceBackupUid != backup.Metadata.Uid)
                return await Publish("Failed", "SourceBackupUidMismatch");
            status.SourceBackupUid = backup.Metadata.Uid;
            if (backup.Status?.Phase is not ("Succeeded" or "Failed"))
                return await Publish("Pending", "AwaitingSourceBackup", 5);
            if (backup.Status.Phase == "Failed" || backup.Spec?.Method != ValkeyBackupMethods.Rdb ||
                backup.Spec.Destination.S3 is not { } source || string.IsNullOrWhiteSpace(backup.Status.ManifestSha256))
                return await Publish("Failed", "InvalidSourceBackup");
            s3 = source;
            if (backup.Spec.TargetRef.Kind != workload.Names.Kind)
                return await Publish("Failed", "InvalidSourceBackup");
            sourceTarget = backup.Status.TargetUid;
            sourceShardCount = backup.Status.ShardCount;
            if (expected != null && !expected.Equals(backup.Status.ManifestSha256, StringComparison.OrdinalIgnoreCase))
                return await Publish("Failed", "ManifestDigestMismatch");
            expected ??= backup.Status.ManifestSha256;
            prefix = DirectoryPrefix(s3, backup.Status.ManifestPath);
            if (prefix == null && !string.IsNullOrWhiteSpace(backup.Status.BackupId))
                prefix = Prefix(s3, backup.Status.BackupId);
        }
        else if (spec.ExternalSource is { } external)
        {
            s3 = external.S3;
            prefix = DirectoryPrefix(s3, external.ManifestKey);
        }
        else return await Publish("Failed", "InvalidSourceBackup");

        if (string.IsNullOrWhiteSpace(prefix) || string.IsNullOrWhiteSpace(s3.Bucket) ||
            workload.IsReservedSecret(s3.CredentialsSecretName) || !S3Validation.TryEndpoint(s3.Endpoint, out _))
            return await Publish("Failed", "InvalidManifestSource");
        var credentialStatus = await S3CredentialPreflight.CheckAsync(reader, ns, s3.CredentialsSecretName, ct);
        if (credentialStatus == S3CredentialStatus.Missing)
            return target.Holds("Restore", uid) ? await Publish("Failed", "S3CredentialsUnavailable") :
                await Publish("Pending", "AwaitingS3Credentials", 5);
        if (credentialStatus == S3CredentialStatus.Invalid) return await Publish("Failed", "InvalidS3Credentials");
        if (resource.Status?.TargetUid == null || resource.Status.SourceBackupUid != status.SourceBackupUid)
            return await Publish("Validating", "SourceBound", 1);

        DownloadedManifestResult downloaded;
        expected ??= status.VerifiedManifestSha256;
        try
        {
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
            deadline.CancelAfter(TimeSpan.FromMinutes(1));
            downloaded = await artifacts.DownloadManifestAsync(ns, s3, prefix, expected, deadline.Token);
        }
        catch (S3ReadException e)
        {
            return await Publish("Failed", e.IsNotFound ? "RestoreObjectNotFound" : "ManifestReadFailed", message: e.Message);
        }
        catch (Exception e) when (e is InvalidDataException or JsonException or ArgumentException or FormatException)
        {
            return await Publish("Failed", e.Message.Contains("SHA-256", StringComparison.OrdinalIgnoreCase)
                ? "ManifestDigestMismatch" : "InvalidManifest");
        }

        var manifest = downloaded.Manifest;
        if (expected != null && !expected.Equals(downloaded.ManifestSha256, StringComparison.OrdinalIgnoreCase) ||
            status.VerifiedManifestSha256 != null && status.VerifiedManifestSha256 != downloaded.ManifestSha256)
            return await Publish("Failed", "ManifestDigestMismatch");
        if (!manifest.HasCompleteCoverage() || manifest.SourceTopology != workload.Names.BackupTopology ||
            manifest.ExpectedShardCount > (workload.Cluster?.Shards ?? 1) ||
            status.SourceBackupUid != null && (manifest.BackupUid != status.SourceBackupUid ||
                manifest.ExpectedShardCount != sourceShardCount) ||
            sourceTarget != null && manifest.TargetUid != sourceTarget)
            return await Publish("Failed", "InvalidManifest");
        status.VerifiedManifestSha256 = downloaded.ManifestSha256;
        status.StartedAt ??= now.UtcDateTime;
        var acl = await reader.ReadAsync<V1Secret>(new(ns, workload.Names.Acl), ct);
        if (acl == null || !target.OwnsAcl(acl) || Credentials(acl) is not { } credentials)
            return await Publish("Validating", "AwaitingTargetCredentials");
        if (resource.Status.VerifiedManifestSha256 == null) return await Publish("Validating", "ManifestVerified", 1);

        var snapshot = await target.ObserveAsync(reader, probe, operations.ObservationOptions, ct);
        if (!target.Holds("Restore", uid))
        {
            var acquired = await operations.AcquireRestoreBarrierAsync(snapshot, uid, ct);
            var fresh = await reader.ResolveAsync(ns, spec.TargetRef, ct);
            if (fresh?.Uid != target.Uid || fresh.Paused || fresh.Deleting) return After(2);
            if (fresh.Completed == uid) return await Publish("Succeeded", "RestoreSucceeded");
            if (acquired != ExecutionStatus.Succeeded || !fresh.Holds("Restore", uid))
                return await Publish("Validating", "WaitingForBarrier", 5);
            target = fresh;
            snapshot = await target.ObserveAsync(reader, probe, operations.ObservationOptions, ct);
        }

        bool staging = false;
        foreach (var pod in await reader.ListAsync<V1Pod>(new()
        {
            Namespace = ns,
            LabelSelectorObject = new() { MatchLabels = new Dictionary<string, string> { [WorkloadLabels.TargetUid] = target.Uid } }
        }, ct))
        {
            if (Label(pod, WorkloadLabels.TargetUid) != target.Uid || pod.Metadata.DeletionTimestamp != null ||
                pod.Spec?.InitContainers?.Any(c => c.Name == ValkeyToolContract.SubcommandRestore) != true) continue;
            var init = pod.Status?.InitContainerStatuses?.FirstOrDefault(c => c.Name == ValkeyToolContract.SubcommandRestore);
            if (init == null) continue;
            if (InitFailure(pod.Metadata.Name, init) is { } failure)
                return await Publish("Failed", failure.Reason, message: failure.Message);
            staging |= init.State?.Terminated?.ExitCode != (int)ValkeyToolExitCode.Success;
        }

        var input = new ColdRestoreInput(meta.Name, manifest, s3, prefix, downloaded.ManifestSha256, uid, spec.Spool, toolImage);
        var users = (await AclUserSelection.ReadAsync(reader, workload, ct)).Applications;
        var result = await operations.VerifyColdRestoreDiffAndCompleteAsync(snapshot, input, credentials, users, ct);
        metrics?.RecordOperationExecution(workload.Names.Kind, "Restore", result);
        if (result == ExecutionStatus.Succeeded)
        {
            var done = await reader.ResolveAsync(ns, spec.TargetRef, ct);
            if (done?.Uid == target.Uid && done.Completed == uid) return await Publish("Succeeded", "RestoreSucceeded");
            return await Publish("Verifying", "AwaitingCompletion");
        }
        if (result is ExecutionStatus.Failed or ExecutionStatus.BlockedByDisruptionBudget)
            recorder?.Event(resource, "Warning", "RestoreBlocked", result.ToString());

        var core = snapshot.Members.Values.Where(m => m.Tier == MemberTier.Core && m.PodReady && !m.PodTerminating).ToArray();
        staging |= core.Where(m => m.MemberId == 0).Select(m => m.ShardId).Distinct().Count() < (workload.Cluster?.Shards ?? 1);
        var phase = staging ? "Staging" : snapshot.Cluster?.AssignedSlotCount == ValkeyToolContract.ClusterSlotCount ||
            snapshot.Sentinel?.ConsensusPrimaryMember is Observation<string>.Known ? "Verifying" : "Reassembling";
        return await Publish(phase, phase);
    }

    private static (string Reason, string Message)? InitFailure(string pod, V1ContainerStatus init)
    {
        // During CrashLoopBackOff kubelet moves the previous exit to lastState.
        // Repeated reconciles of the same exit must not consume the retry budget.
        const int maxRestarts = 3;
        var end = init.State?.Terminated ?? (init.State?.Running == null ? init.LastState?.Terminated : null);
        if (end == null) return null;
        var code = (ValkeyToolExitCode)end.ExitCode;
        var context = $"Pod {pod} restore init container exited with code {end.ExitCode} ({code})";
        switch (code)
        {
            case ValkeyToolExitCode.RestoreObjectNotFound:
                var detail = end.Message?.Trim();
                if (string.IsNullOrEmpty(detail)) detail = "S3 backup object not found. Check the manifest and shard keys.";
                return ("RestoreObjectNotFound", $"{context}. {detail[..Math.Min(detail.Length, 512)]}");
            case ValkeyToolExitCode.Storage or ValkeyToolExitCode.Timeout when init.RestartCount >= maxRestarts:
                return ("RestoreInitRetriesExhausted", $"{context} after {init.RestartCount} restarts. Check S3 connectivity and storage.");
            case ValkeyToolExitCode.RestoreConflict:
                return ("RestoreConflict", $"{context}. Existing data does not match the requested restore.");
            case ValkeyToolExitCode.Usage or ValkeyToolExitCode.Integrity or ValkeyToolExitCode.Protocol or ValkeyToolExitCode.Failure:
                return ("RestoreInitFailed", context);
            default:
                return null;
        }
    }

    private static string? DirectoryPrefix(ValkeyS3DestinationSpec s3, string? key)
    {
        const string suffix = "/" + ValkeyToolContract.BackupManifestFileName;
        key = key?.Trim('/');
        var root = s3.Prefix?.Trim('/');
        string? prefix;
        if (key == ValkeyToolContract.BackupManifestFileName) prefix = root;
        else
        {
            if (key == null || !key.EndsWith(suffix, StringComparison.Ordinal)) return null;
            var directory = key[..^suffix.Length].TrimEnd('/');
            prefix = string.IsNullOrWhiteSpace(root) || directory == root || directory.StartsWith(root + "/", StringComparison.Ordinal)
                ? directory : Prefix(s3, directory);
        }
        return string.IsNullOrWhiteSpace(prefix) || prefix.Contains('\\') ||
            prefix.Split('/').Any(segment => segment is "" or "." or "..") ? null : prefix;
    }

    private static IEnumerable<ReconcileRequest> Map(string ns, string? name) =>
        string.IsNullOrWhiteSpace(name) ? [] : [new(ns, name)];

    private IEnumerable<ReconcileRequest> MapPod(V1Pod pod, CancellationToken ct)
    {
        var ns = pod.Metadata.NamespaceProperty;
        var name = Label(pod, WorkloadLabels.Target);
        var kind = Label(pod, WorkloadLabels.Kind);
        var uid = Label(pod, WorkloadLabels.TargetUid);
        if (string.IsNullOrWhiteSpace(name) || string.IsNullOrWhiteSpace(kind) || string.IsNullOrWhiteSpace(uid)) return [];
        var target = client.ResolveAsync(ns, new() { Name = name, Kind = kind }, ct).GetAwaiter().GetResult();
        return target != null && target.Uid == uid && target.Completed == null
            ? Map(ns, (target.Workload.Cluster?.Bootstrap ?? target.Workload.Sentinel?.Bootstrap)?.RestoreName) : [];
    }

    private IEnumerable<ReconcileRequest> MapBackup(ValkeyBackup backup, CancellationToken ct) =>
        client.ListAsync<ValkeyRestore>(new() { Namespace = backup.Metadata.NamespaceProperty }, ct).GetAwaiter().GetResult()
            .Where(r => r.Spec?.BackupName == backup.Metadata.Name)
            .Select(r => new ReconcileRequest(r.Metadata.NamespaceProperty, r.Metadata.Name));

    public void SetupWithManager(IManager mgr) => Ctrl.NewControllerManagedBy(mgr).For<ValkeyRestore>().Named("valkeyrestore")
        .Watches<ValkeyCluster>(c => Map(c.Metadata.NamespaceProperty, c.Spec?.Bootstrap?.RestoreName))
        .Watches<ValkeySentinel>(s => Map(s.Metadata.NamespaceProperty, s.Spec?.Bootstrap?.RestoreName))
        .Watches<ValkeyBackup>(new EnqueueRequestsFromMapFunc<ValkeyBackup>(MapBackup))
        .Watches<V1Pod>(new EnqueueRequestsFromMapFunc<V1Pod>(MapPod)).Complete(this);
}
