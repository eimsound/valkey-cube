using System.Globalization;
using System.Security.Cryptography;
using System.Text;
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
using ValkeyCube.Workloads;
using k8s.Models;
using static ValkeyCube.Controllers.Peripheral;

namespace ValkeyCube.Controllers;

[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyscheduledbackups"], Verbs = ["get", "list", "watch"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyscheduledbackups/status"], Verbs = ["patch"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeybackups"], Verbs = ["get", "list", "watch", "create", "delete"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyscheduledbackups/finalizers"], Verbs = ["update"])]
public sealed class ValkeyScheduledBackupReconciler(IKubeClient client, Scheme scheme, ILogger<ValkeyScheduledBackupReconciler>? logger,
    IReader? apiReader, IEventRecorder? recorder = null,
    ValkeyOperatorMetrics? metrics = null, TimeProvider? clock = null) : IReconciler
{
    public ValkeyScheduledBackupReconciler(IKubeClient client, Scheme scheme, ILogger<ValkeyScheduledBackupReconciler>? logger = null)
        : this(client, scheme, logger, client) { }

    private readonly IReader reader = apiReader ?? client;

    public async Task<ReconcileResult> ReconcileAsync(ReconcileRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(scheme);
        logger?.LogDebug("Reconciling ValkeyScheduledBackup {Key}", request.NamespacedName);
        var resource = await reader.ReadAsync<ValkeyScheduledBackup>(request.NamespacedName, ct);
        if (resource?.Spec is not { } spec) return ReconcileResult.Empty;
        var meta = resource.Metadata;
        var ns = meta.NamespaceProperty;
        var uid = meta.Uid;
        var now = (clock ?? TimeProvider.System).GetUtcNow();
        if (meta.DeletionTimestamp != null) return ReconcileResult.Empty;
        var status = Project<ValkeyScheduledBackupStatusApplyConfiguration>(resource.Status);
        status.ObservedGeneration = meta.Generation;

        async Task<ReconcileResult> Publish(string reason, ReconcileResult result, bool degraded = false, string? message = null)
        {
            status.Conditions = Conditions(meta, resource.Status?.Conditions, now, reason,
                reason is "Scheduled" or "Active", degraded, message, spec.Suspend);
            if (!Same(resource.Status, status))
            {
                await client.Status().ApplyAsync(ValkeyScheduledBackupApplyConfiguration.Create(meta.Name, ns)
                    .WithUid(uid).WithResourceVersion(meta.ResourceVersion).WithStatus(status),
                    new ApplyOptions { FieldManager = FieldManagers.ScheduledBackupController, Force = true }, ct);
                if (degraded) recorder?.Event(resource, "Warning", reason, message ?? reason);
            }
            return result;
        }

        if (spec.Template.Destination.InvalidEndpointField() != null)
            return await Publish("InvalidS3Destination", ReconcileResult.Empty, true);

        CronSchedule schedule;
        DateTimeOffset next;
        try
        {
            schedule = new(spec.Schedule, spec.Timezone);
            next = schedule.Next(now);
        }
        catch (FormatException e)
        {
            return await Publish("InvalidSchedule", ReconcileResult.Empty, true, $"spec.schedule: {e.Message}");
        }
        catch (Exception e) when (e is TimeZoneNotFoundException or InvalidTimeZoneException)
        {
            return await Publish("UnknownTimezone", ReconcileResult.Empty, true,
                $"spec.timezone: Cannot load '{spec.Timezone}'. Use UTC or an IANA time zone name.");
        }

        var target = await reader.ResolveAsync(ns, spec.TargetRef, ct);
        if (target == null || target.Deleting) return await Publish("AwaitingTarget", After(5));
        if (status.TargetUid != null && status.TargetUid != target.Uid)
            return await Publish("TargetUidMismatch", ReconcileResult.Empty, true);
        status.TargetUid = target.Uid;
        if (resource.Status?.TargetUid == null) return await Publish("TargetBound", ReconcileResult.RequeueNow());

        bool Owned(ValkeyBackup b) => b.Metadata.OwnerReferences?.Any(o => o.Controller == true && o.Uid == uid) == true;
        var children = (await reader.ListAsync<ValkeyBackup>(new() { Namespace = ns }, ct)).Where(Owned)
            .OrderBy(b => b.Metadata.CreationTimestamp).ThenBy(b => b.Metadata.Name, StringComparer.Ordinal).ToList();
        var active = children.FirstOrDefault(b => b.Status?.Phase is not ("Succeeded" or "Failed"));
        status.ActiveBackupName = active?.Metadata.Name;
        var terminal = children.Where(b => b.Status?.Phase is "Succeeded" or "Failed").ToList();
        var success = terminal.Where(b => b.Status!.Phase == "Succeeded")
            .OrderBy(b => b.Status!.CompletedAt ?? b.Metadata.CreationTimestamp).LastOrDefault();
        if (success != null && (success.Status!.CompletedAt ?? success.Metadata.CreationTimestamp) is { } completed &&
            (status.LastSuccessfulTime == null || completed >= status.LastSuccessfulTime))
        {
            status.LastSuccessfulBackupName = success.Metadata.Name;
            status.LastSuccessfulTime = completed;
        }
        var expired = terminal.GroupBy(b => b.Status!.Phase)
            .SelectMany(group => group.Reverse().Skip(spec.RetentionCount))
            .Where(b => b.Metadata.DeletionTimestamp == null && b.Metadata.Name != status.LastSuccessfulBackupName)
            .ToArray();
        if (expired.Length > 0)
        {
            var protectedNames = (await reader.ListAsync<ValkeyRestore>(new() { Namespace = ns }, ct))
                .Where(r => r.Status?.Phase is not ("Succeeded" or "Failed"))
                .Select(r => r.Spec?.BackupName).ToHashSet(StringComparer.Ordinal);
            foreach (var child in expired)
                if (!protectedNames.Contains(child.Metadata.Name)) await client.DeleteOwnedAsync(child, ct);
        }

        // Recover the scheduling cursor after a create succeeded but publishing status was interrupted.
        const string slot = WorkloadLabels.Prefix + "scheduled-at";
        foreach (var child in children)
            if (child.Metadata.Annotations?.TryGetValue(slot, out var value) == true &&
                DateTimeOffset.TryParseExact(value, "O", CultureInfo.InvariantCulture, DateTimeStyles.None, out var time) &&
                (status.LastScheduledTime == null || time.UtcDateTime > status.LastScheduledTime))
                status.LastScheduledTime = time.UtcDateTime;
        if (spec.Suspend) return await Publish("Suspended", ReconcileResult.Empty);
        if (active != null) return await Publish("Active", ReconcileResult.Empty);
        if (target.Paused) return await Publish("TargetPaused", After(20));

        var anchor = Utc(status.LastScheduledTime ?? meta.CreationTimestamp ?? now.UtcDateTime);
        if (schedule.Latest(now, anchor) is { } due)
        {
            status.LastScheduledTime = due.UtcDateTime;
            if (spec.MissedRunPolicy == "Skip" && now - due >= TimeSpan.FromMinutes(1))
                recorder?.Event(resource, "Normal", "MissedRunsSkipped", "Skipped stale backup occurrences");
            else
            {
                var child = Child(resource, due);
                try { await client.CreateAsync(child, cancellationToken: ct); }
                catch (Exception e) when (KubeErrorHelper.IsAlreadyExists(e) || KubeErrorHelper.IsConflict(e))
                {
                    var existing = await reader.GetAsync<ValkeyBackup>(new(ns, child.Metadata.Name), ct);
                    if (!Owned(existing))
                    {
                        status.LastScheduledTime = resource.Status?.LastScheduledTime;
                        return await Publish("ForeignBackup", After(30), true);
                    }
                }
                status.ActiveBackupName = child.Metadata.Name;
                metrics?.RecordOperationExecution(resource.Kind, "ScheduleBackup", ExecutionStatus.Succeeded);
            }
        }
        return await Publish("Scheduled", ReconcileResult.After(next - now));
    }

    private static ValkeyBackup Child(ValkeyScheduledBackup parent, DateTimeOffset due)
    {
        var meta = parent.Metadata;
        var spec = parent.Spec!;
        var template = spec.Template;
        string prefix = meta.Name;
        if (prefix.Length > 50 || prefix.Contains('.'))
            prefix = "backup-" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(meta.Uid)))[..24];
        return new()
        {
            Metadata = new()
            {
                Name = prefix + "-" + due.ToString("yyyyMMddHHmm", CultureInfo.InvariantCulture),
                NamespaceProperty = meta.NamespaceProperty,
                Labels = new Dictionary<string, string> { [WorkloadLabels.Prefix + "schedule-uid"] = meta.Uid },
                Annotations = new Dictionary<string, string> { [WorkloadLabels.Prefix + "scheduled-at"] = due.ToString("O", CultureInfo.InvariantCulture) },
                OwnerReferences = [new() { ApiVersion = parent.ApiVersion, Kind = parent.Kind, Name = meta.Name,
                    Uid = meta.Uid, Controller = true, BlockOwnerDeletion = true }]
            },
            Spec = new()
            {
                TargetRef = spec.TargetRef.DeepCopy(),
                Method = template.Method,
                Destination = template.Destination.DeepCopy(),
                AllowPrimaryFallback = template.AllowPrimaryFallback,
                TtlSeconds = template.TtlSeconds,
                ArtifactRetentionPolicy = template.ArtifactRetentionPolicy
            }
        };
    }

    public void SetupWithManager(IManager mgr) => Ctrl.NewControllerManagedBy(mgr).For<ValkeyScheduledBackup>()
        .Named("valkeyscheduledbackup").Owns<ValkeyBackup>().Complete(this);
}
