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
using KubeMachinery.Serialization;
using Microsoft.Extensions.Logging;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Metrics;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads.Jobs;
using ValkeyCube.Workloads;
using k8s.Models;
using static ValkeyCube.Controllers.LiveBackupArtifactStore;
using static ValkeyCube.Controllers.Peripheral;
using static ValkeyCube.Controllers.PeripheralTarget;
using static ValkeyCube.Workloads.Jobs.VolumeSnapshotProjector;

namespace ValkeyCube.Controllers;

[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeybackups"], Verbs = ["get", "list", "watch", "patch", "delete"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeybackups/status"], Verbs = ["patch"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeybackups/finalizers"], Verbs = ["update"])]
[KubebuilderRbac(Groups = ["batch"], Resources = ["jobs"], Verbs = ["get", "list", "watch", "create", "delete"])]
[KubebuilderRbac(Groups = ["snapshot.storage.k8s.io"], Resources = ["volumesnapshots"], Verbs = ["get", "list", "create", "patch", "delete"])]
public sealed class ValkeyBackupReconciler(IKubeClient client, Scheme scheme, ILogger<ValkeyBackupReconciler>? logger,
    IReader? apiReader, PeripheralOperationCoordinator? coordinator = null, IValkeyNodeProbe? probe = null,
    IRestMapper? restMapper = null, IBackupArtifactStore? artifactStore = null, IEventRecorder? recorder = null,
    ValkeyOperatorMetrics? metrics = null, TimeProvider? clock = null, string? toolImage = null, int? ttlSecondsAfterFinished = null) : IReconciler
{
    public ValkeyBackupReconciler(IKubeClient client, Scheme scheme, ILogger<ValkeyBackupReconciler>? logger = null)
        : this(client, scheme, logger, client) { }

    private readonly IReader reader = apiReader ?? client;
    private const string Finalizer = "valkey.valkey-cube.io/backup-finalizer";
    private readonly PeripheralOperationCoordinator operations = coordinator ??
        new(new(new(client, clock), new LiveValkeyExecutionTransport(apiReader ?? client)));
    private readonly IBackupArtifactStore artifacts = artifactStore ?? new LiveBackupArtifactStore(apiReader ?? client);

    public async Task<ReconcileResult> ReconcileAsync(ReconcileRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(scheme);
        logger?.LogDebug("Reconciling ValkeyBackup {Key}", request.NamespacedName);
        var resource = await reader.ReadAsync<ValkeyBackup>(request.NamespacedName, ct);
        if (resource?.Spec is not { } spec) return ReconcileResult.Empty;
        var meta = resource.Metadata;
        var ns = meta.NamespaceProperty;
        var uid = meta.Uid;
        var now = (clock ?? TimeProvider.System).GetUtcNow();
        bool deleting = meta.DeletionTimestamp != null;
        if (!ControllerUtil.ContainsFinalizer(resource, Finalizer))
            return deleting ? ReconcileResult.Empty : await client.FinalizerAsync(resource, Finalizer, ct);
        var status = Project<ValkeyBackupStatusApplyConfiguration>(resource.Status);
        status.ObservedGeneration = meta.Generation;

        var jobName = status.JobName ?? WorkloadNaming.BackupJob(meta.Name, uid);
        var s3 = spec.Destination.S3;
        bool rdb = spec.Method == ValkeyBackupMethods.Rdb;
        if (!deleting && status.Phase is "Succeeded" or "Failed") return await Expire();

        async Task<ReconcileResult> Expire()
        {
            if (spec.TtlSeconds is not long ttl || status.CompletedAt is not DateTime completed)
                return ReconcileResult.Empty;
            var start = Utc(completed);
            var seconds = Math.Clamp(ttl, 0, 315360000);
            var expires = start > DateTimeOffset.MaxValue.AddSeconds(-seconds)
                ? DateTimeOffset.MaxValue : start.AddSeconds(seconds);
            if (expires > now) return ReconcileResult.After(expires - now);
            var restores = await reader.ListAsync<ValkeyRestore>(new() { Namespace = ns }, ct);
            if (restores.Any(r => r.Spec?.BackupName == meta.Name && r.Status?.Phase is not ("Succeeded" or "Failed")))
                return After(30);
            await client.DeleteOwnedAsync(resource, ct);
            return ReconcileResult.Empty;
        }

        async Task<ReconcileResult> Publish(string phase, string reason, int delay = 2, string? message = null)
        {
            bool degraded = phase == "Failed";
            status.Phase = phase;
            if (degraded)
            {
                status.ShardCount = null;
                status.ManifestPath = null;
                status.ManifestSha256 = null;
                status.TotalBytes = null;
                status.RdbFormat = null;
            }
            if (phase is "Succeeded" or "Failed") status.CompletedAt = (clock ?? TimeProvider.System).GetUtcNow().UtcDateTime;
            status.Conditions = Conditions(meta, resource.Status?.Conditions, now, reason, phase == "Succeeded", degraded, message);
            if (!Same(resource.Status, status))
            {
                var patch = ValkeyBackupApplyConfiguration.Create(meta.Name, ns)
                    .WithUid(uid).WithResourceVersion(meta.ResourceVersion).WithStatus(status);
                await client.Status().ApplyAsync(patch, new ApplyOptions { FieldManager = FieldManagers.BackupController, Force = true }, ct);
                meta.ResourceVersion = patch.Metadata!.ResourceVersion!;
                if (degraded) recorder?.Event(resource, "Warning", reason, message ?? reason);
            }
            return status.CompletedAt != null ? await Expire() : After(delay);
        }

        async Task<bool> Abort()
        {
            var live = await reader.ResolveAsync(ns, spec.TargetRef, ct);
            if (live == null || live.Uid != status.TargetUid || !live.Holds("BackupBarrier", uid)) return true;
            var observed = await live.ObserveAsync(reader, probe, operations.ObservationOptions, ct);
            return await operations.AbortBackupBarrierAsync(observed, uid, ct) == ExecutionStatus.Succeeded;
        }

        async Task<ReconcileResult> Fail(string reason, string? detail = null)
        {
            if (!await Abort()) return After(2);
            return await Publish("Failed", reason, message: detail);
        }

        async Task DeleteJob()
        {
            var owned = await reader.ReadAsync<V1Job>(new(ns, jobName), ct);
            if (owned != null && Label(owned, WorkloadLabels.BackupUid) == uid)
                await client.DeleteOwnedAsync(owned, ct);
        }

        var target = await reader.ResolveAsync(ns, spec.TargetRef, ct);
        if (deleting)
        {
            if (!await Abort()) return After(2);
            await DeleteJob();
            if (spec.ArtifactRetentionPolicy == ValkeyRetentionPolicies.Delete)
            {
                if (rdb && s3 != null && !string.IsNullOrWhiteSpace(status.BackupId) &&
                    (target == null || !target.Workload.IsReservedSecret(s3.CredentialsSecretName)))
                    await artifacts.DeleteBackupPrefixAsync(ns, s3, Prefix(s3, status.BackupId), ct);
                if (!rdb && status.TargetUid != null && await Mapped(ct))
                    foreach (var item in await reader.ListAsync(VolumeSnapshot, new() { Namespace = ns }, ct))
                        if (Label(item, WorkloadLabels.BackupUid) == uid && Label(item, WorkloadLabels.TargetUid) == status.TargetUid)
                            await client.DeleteOwnedAsync(item, ct);
            }
            return await client.FinalizerAsync(resource, Finalizer, ct);
        }

        // A crash after release can delay terminal status until after the capture deadline.
        if (target?.Operation is { Kind: "BackupBarrier", Phase: "Succeeded" } op &&
            target.Uid == status.TargetUid && op.RequestUid == uid && status.ShardCount != null)
            return await Publish("Succeeded", "BackupSucceeded");

        // Include the crash window between taking the barrier and publishing StartedAt.
        var start = status.StartedAt ?? (target?.Holds("BackupBarrier", uid) == true ? target.Operation?.StartedAt : null)
            ?? meta.CreationTimestamp;
        if (start != null && now - Utc(start.Value) >= TimeSpan.FromHours(1))
        {
            if (rdb)
            {
                await DeleteJob();
                var remaining = await reader.ReadAsync<V1Job>(new(ns, jobName), ct);
                if (remaining != null && Label(remaining, WorkloadLabels.BackupUid) == uid) return After(2);
                var workers = await reader.ListAsync<V1Pod>(new()
                {
                    Namespace = ns,
                    LabelSelectorObject = new() { MatchLabels = new Dictionary<string, string> { [WorkloadLabels.BackupUid] = uid } }
                }, ct);
                if (workers.Any(p => p.Status?.Phase is not ("Succeeded" or "Failed")))
                    return await Publish("Running", "AwaitingWorkerTermination", 2);
            }
            else if (await Mapped(ct))
            {
                bool deletingSnapshot = false;
                foreach (var item in await reader.ListAsync(VolumeSnapshot, new() { Namespace = ns }, ct))
                {
                    if (Label(item, WorkloadLabels.BackupUid) != uid || Label(item, WorkloadLabels.TargetUid) != status.TargetUid ||
                        InspectVolumeSnapshot(item).ReadyToUse == true) continue;
                    await client.DeleteOwnedAsync(item, ct);
                    deletingSnapshot = true;
                }
                if (deletingSnapshot) return await Publish("Verifying", "AwaitingSnapshotTermination", 2);
            }
            return await Fail("BackupDeadlineExceeded");
        }
        if (spec.Destination.InvalidEndpointField() != null) return await Fail("InvalidS3Destination");
        if (target == null) return await Publish("Pending", "AwaitingTarget", 5);
        if (status.TargetUid != null && status.TargetUid != target.Uid) return await Fail("TargetUidMismatch");
        status.TargetUid = target.Uid;
        var workload = target.Workload;
        if (target.Paused) return await Publish("Pending", "TargetPaused", 20);
        if (target.Deleting) return await Fail("TargetDeleting");
        if (rdb)
        {
            if (s3 == null || string.IsNullOrWhiteSpace(s3.Bucket) || workload.IsReservedSecret(s3.CredentialsSecretName))
                return await Fail("InvalidS3Destination");
            var credentialStatus = await S3CredentialPreflight.CheckAsync(reader, ns, s3.CredentialsSecretName, ct);
            if (credentialStatus == S3CredentialStatus.Missing)
                return target.Holds("BackupBarrier", uid) ? await Fail("S3CredentialsUnavailable") :
                    await Publish("Pending", "AwaitingS3Credentials", 5);
            if (credentialStatus == S3CredentialStatus.Invalid) return await Fail("InvalidS3Credentials");
        }
        else
        {
            if (spec.Destination.VolumeSnapshot == null) return await Fail("InvalidSnapshotDestination");
            if (!await Mapped(ct)) return await Fail("VolumeSnapshotCrdNotInstalled");
        }
        status.BackupId ??= uid;
        if (resource.Status?.TargetUid == null || resource.Status.BackupId == null)
            return await Publish("Pending", "TargetBound", 1);

        var job = rdb ? await reader.ReadAsync<V1Job>(new(ns, jobName), ct) : null;
        if (job != null && (Label(job, WorkloadLabels.BackupUid) != uid ||
            job.Metadata.OwnerReferences?.Any(o => o.Controller == true && o.Uid != uid) == true))
            return await Fail("ForeignJob");
        if (rdb && job == null && status.JobName != null) return await Fail("BackupJobMissing");
        if ((job != null || status.StartedAt != null) && !target.Holds("BackupBarrier", uid))
            return await Fail("BackupBarrierLost");

        var snapshot = await target.ObserveAsync(reader, probe, operations.ObservationOptions, ct);
        var (outcome, barrier) = await operations.AcquireBackupBarrierAsync(snapshot, uid, spec.AllowPrimaryFallback, ct);
        metrics?.RecordOperationExecution(workload.Names.Kind, "BackupBarrier", outcome);
        if (barrier == null)
        {
            if (outcome == ExecutionStatus.Blocked && (job != null || status.StartedAt != null))
            {
                if (!await Abort()) return After(2);
                if (job != null) await DeleteJob();
                return await Publish("Failed", "TopologyChangedDuringCapture");
            }
            // An interrupted create can leave a stale selection with no capture to protect.
            if (outcome == ExecutionStatus.Blocked && target.Holds("BackupBarrier", uid) && !await Abort()) return After(2);
            return await Publish("Pending", "WaitingForBarrier", 5);
        }
        status.StartedAt ??= now.UtcDateTime;
        if (rdb)
        {
            var version = status.ValkeyVersion ?? snapshot.Members[barrier.ShardSources[0].MemberName].Live!.Version.ToString();
            status.ValkeyVersion = version;
            var prefix = Prefix(s3!, status.BackupId);
            if (job == null)
            {
                try
                {
                    var configuration = BackupJobBuilder.Build(workload, resource, barrier.Sources, version, prefix, toolImage, ttlSecondsAfterFinished);
                    var desired = KubeJsonSerializer.Deserialize<V1Job>(KubeJsonSerializer.Serialize(configuration))!;
                    await client.CreateAsync(desired, cancellationToken: ct);
                }
                catch (Exception e) when (KubeErrorHelper.IsAlreadyExists(e) || KubeErrorHelper.IsConflict(e)) { return After(1); }
                catch (Exception e) when (e is FormatException or OverflowException or ArgumentException) { return await Fail("InvalidBackupJob"); }
                status.JobName = jobName;
                return await Publish("Running", "JobCreated");
            }
            status.JobName = jobName;
            var pods = (await reader.ListAsync<V1Pod>(new()
            {
                Namespace = ns,
                LabelSelectorObject = new() { MatchLabels = new Dictionary<string, string> { [WorkloadLabels.BackupUid] = uid } }
            }, ct))
                .Where(p => Label(p, WorkloadLabels.BackupUid) == uid &&
                    p.Metadata.OwnerReferences?.Any(o => o.Controller == true && o.Uid != job.Metadata.Uid) != true).ToList();
            bool Condition(string type) => job.Status?.Conditions?.Any(c => c.Type == type && c.Status == "True") == true;
            if (job.Status?.Failed > 0 || Condition("Failed") || pods.Any(p => p.Status?.Phase == "Failed"))
            {
                var failed = pods.SelectMany(p => (p.Status?.InitContainerStatuses ?? []).Concat(p.Status?.ContainerStatuses ?? []))
                    .FirstOrDefault(c => c.State?.Terminated?.ExitCode != null && c.State.Terminated.ExitCode != 0);
                return await Fail("BackupJobFailed", failed?.State.Terminated is { } end ?
                    $"{failed.Name} exited with code {end.ExitCode} ({end.Reason}) {end.Message}" : "Backup Job failed");
            }
            if (!(job.Status?.Succeeded > 0 || Condition("Complete")))
            {
                bool uploading = pods.Any(p => p.Status?.InitContainerStatuses is { Count: > 0 } init &&
                    init.All(i => i.State?.Terminated?.ExitCode == 0));
                return uploading ? await Publish("Uploading", "Uploading") : await Publish("Running", "Capturing");
            }
            try
            {
                var log = pods.SelectMany(p => p.Status?.ContainerStatuses ?? [])
                    .FirstOrDefault(c => c.Name == "upload")?.State?.Terminated?.Message;
                var summary = string.IsNullOrWhiteSpace(log) ? null :
                    JsonSerializer.Deserialize(log, ProtocolJsonContext.Default.ToolUploadSummary);
                var path = $"{prefix}/{ValkeyToolContract.BackupManifestFileName}";
                if (summary != null && (summary.BackupUid != uid || summary.TargetUid != target.Uid || summary.ManifestKey != path ||
                    summary.ContractVersion != ValkeyToolContract.ContractVersion)) return await Fail("InvalidUploadSummary");
                using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
                deadline.CancelAfter(TimeSpan.FromMinutes(1));
                var verified = await artifacts.DownloadManifestAsync(ns, s3!, prefix, summary?.ManifestSha256, deadline.Token);
                var manifest = verified.Manifest;
                if (!manifest.HasCompleteCoverage() || manifest.SourceTopology != workload.Names.BackupTopology ||
                    manifest.BackupUid != uid || manifest.TargetUid != target.Uid ||
                    manifest.ExpectedShardCount != barrier.ShardSources.Count ||
                    summary != null && (summary.ShardCount != manifest.ExpectedShardCount ||
                        !verified.ManifestSha256.Equals(summary.ManifestSha256, StringComparison.OrdinalIgnoreCase)))
                    return await Fail("InvalidManifest");
                var artifactsById = manifest.Shards.ToDictionary(s => s.ShardId, StringComparer.Ordinal);
                if (barrier.ShardSources.Any(s => !artifactsById.TryGetValue(s.ShardId, out var artifact) ||
                    !artifact.Slots.SequenceEqual(s.Target.Slots)))
                    return await Fail("InvalidManifest");
                status.ManifestPath = path;
                status.ManifestSha256 = verified.ManifestSha256;
                status.TotalBytes = manifest.Shards.Sum(s => s.Length);
                status.RdbFormat = ValkeyToolContract.SupportedRdbMagic;
            }
            catch (Exception e) when (e is InvalidDataException or JsonException or OverflowException or FormatException or ArgumentException)
            {
                return await Fail("InvalidManifest");
            }
        }
        else
        {
            var projector = new VolumeSnapshotProjector(client, restMapper);
            var observed = new List<VolumeSnapshotObservation>();
            foreach (var source in barrier.ShardSources)
            {
                var result = await projector.ProjectVolumeSnapshotAsync(workload, resource, source.ShardId, source.PvcName, ct);
                if (result != EcosystemProjectionStatus.Applied) return await Fail(result.ToString());
                var name = WorkloadNaming.VolumeSnapshot(meta.Name, uid, source.ShardId, source.PvcName);
                var item = await reader.GetAsync(new(ns, name), new UnstructuredObject { GroupVersionKind = VolumeSnapshot }, ct);
                if (Label(item, WorkloadLabels.TargetUid) != target.Uid || Label(item, WorkloadLabels.BackupUid) != uid)
                    return await Fail("ForeignOwner");
                var info = InspectVolumeSnapshot(item);
                if (info.ErrorMessage != null) return await Fail("VolumeSnapshotFailed", info.ErrorMessage);
                observed.Add(info);
            }
            if (observed.Any(s => s.ReadyToUse != true)) return await Publish("Verifying", "WaitingForSnapshots");
            try
            {
                status.TotalBytes = observed.All(s => s.RestoreSize != null)
                    ? observed.Sum(s => BackupJobBuilder.ParseKubernetesQuantityBytes(s.RestoreSize!)) : null;
            }
            catch (Exception e) when (e is FormatException or ArgumentOutOfRangeException or OverflowException) { status.TotalBytes = null; }
        }

        // Persist verified artifact facts before DP6 releases the lock. A retry can recover
        // from the matching terminal checkpoint without trusting a newly acquired barrier.
        status.ShardCount = barrier.ShardSources.Count;
        await Publish("Verifying", "VerifyingCapture");
        var fresh = await reader.ResolveAsync(ns, spec.TargetRef, ct);
        if (fresh?.Uid != target.Uid || fresh.Paused) return After(2);
        var verification = await fresh.ObserveAsync(reader, probe, operations.ObservationOptions, ct);
        var verifiedStatus = await operations.VerifyAndReleaseBackupBarrierAsync(verification, barrier, ct);
        if (verifiedStatus == ExecutionStatus.Failed) return await Publish("Failed", "CaptureTopologyChanged");
        if (verifiedStatus != ExecutionStatus.Succeeded) return After(2);
        return await Publish("Succeeded", "BackupSucceeded");
    }

    private async Task<bool> Mapped(CancellationToken ct) => restMapper != null && await restMapper.TryMapAsync(VolumeSnapshot, ct) != null;

    private IEnumerable<ReconcileRequest> MapPod(V1Pod pod, CancellationToken ct)
    {
        var ns = pod.Metadata.NamespaceProperty;
        var uid = Label(pod, WorkloadLabels.BackupUid);
        if (!string.IsNullOrWhiteSpace(uid))
            return client.ListAsync<ValkeyBackup>(new() { Namespace = ns }, ct).GetAwaiter().GetResult()
                .Where(b => b.Metadata.Uid == uid).Select(b => new ReconcileRequest(ns, b.Metadata.Name));
        var name = Label(pod, WorkloadLabels.Backup);
        return string.IsNullOrWhiteSpace(name) ? [] : [new(ns, name)];
    }

    public void SetupWithManager(IManager mgr) => Ctrl.NewControllerManagedBy(mgr).For<ValkeyBackup>()
        .Named("valkeybackup").Owns<V1Job>().Watches<V1Pod>(new EnqueueRequestsFromMapFunc<V1Pod>(MapPod)).Complete(this);
}
