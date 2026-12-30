using System.Text.Json.Nodes;
using ControllerRuntime.Client;
using KubeMachinery.Apply;
using KubeMachinery.ManagedFields;
using KubeMachinery.Meta;
using KubeMachinery.Schema;
using KubeMachinery.StructuredMergeDiff;
using ValkeyCube.Api.V1alpha1;

namespace ValkeyCube.Workloads.Jobs;

public sealed record VolumeSnapshotObservation(bool? ReadyToUse, string? RestoreSize, string? ErrorMessage);

public sealed class VolumeSnapshotProjector(IKubeClient client, IRestMapper? restMapper)
{
    public static readonly GroupVersionKind VolumeSnapshot = new("snapshot.storage.k8s.io", "v1", "VolumeSnapshot");

    public async Task<EcosystemProjectionStatus> ProjectVolumeSnapshotAsync(WorkloadTarget target, ValkeyBackup backup,
        string shardId, string pvcName, CancellationToken ct)
    {
        if (restMapper == null || await restMapper.TryMapAsync(VolumeSnapshot, ct) == null)
            return EcosystemProjectionStatus.CrdNotInstalled;

        ArgumentException.ThrowIfNullOrWhiteSpace(shardId);
        ArgumentException.ThrowIfNullOrWhiteSpace(pvcName);
        var labels = WorkloadLabels.ForBackup(target, backup);
        if (backup.Spec!.Method != ValkeyBackupMethods.VolumeSnapshot || backup.Spec.Destination.VolumeSnapshot is not { } destination)
            throw new ArgumentException("Expected a VolumeSnapshot backup", nameof(backup));
        labels[WorkloadLabels.ShardId] = shardId;
        var name = WorkloadNaming.VolumeSnapshot(backup.Metadata.Name, backup.Metadata.Uid, shardId, pvcName);
        var labelObject = new JsonObject();
        foreach (var (key, value) in labels) labelObject[key] = value;
        var metadata = new JsonObject
        {
            ["name"] = name,
            ["namespace"] = target.Namespace,
            ["labels"] = labelObject
        };
        if (backup.Spec.ArtifactRetentionPolicy == ValkeyRetentionPolicies.Delete)
            metadata["ownerReferences"] = new JsonArray(new JsonObject
            {
                ["apiVersion"] = backup.ApiVersion,
                ["kind"] = backup.Kind,
                ["name"] = backup.Metadata.Name,
                ["uid"] = backup.Metadata.Uid,
                ["controller"] = true,
                ["blockOwnerDeletion"] = true
            });
        var spec = new JsonObject { ["source"] = new JsonObject { ["persistentVolumeClaimName"] = pvcName } };
        if (!string.IsNullOrWhiteSpace(destination.VolumeSnapshotClassName))
            spec["volumeSnapshotClassName"] = destination.VolumeSnapshotClassName;
        var snapshot = new UnstructuredObject(new JsonObject
        {
            ["apiVersion"] = VolumeSnapshot.ApiVersion,
            ["kind"] = VolumeSnapshot.Kind,
            ["metadata"] = metadata,
            ["spec"] = spec
        });

        const string manager = FieldManagers.BackupController;
        try
        {
            var existing = await client.GetAsync(new(target.Namespace, name), new UnstructuredObject { GroupVersionKind = VolumeSnapshot }, ct);
            // Retained snapshots have no controller reference. Check both immutable UIDs before applying.
            var current = existing.Metadata.Labels;
            if (current?.TryGetValue(WorkloadLabels.BackupUid, out var uid) != true || uid != backup.Metadata.Uid ||
                !current.TryGetValue(WorkloadLabels.TargetUid, out var targetUid) || targetUid != target.Uid)
                return EcosystemProjectionStatus.ForeignOwner;
            var owned = ManagedFieldsExtractor.ExtractInto(existing, ParseableType.Deduced, manager, new UnstructuredObject());
            owned.Name = name;
            owned.Namespace = target.Namespace;
            if (JsonNode.DeepEquals(owned.Content, snapshot.Content)) return EcosystemProjectionStatus.Applied;
        }
        catch (Exception ex) when (KubeErrorHelper.IsNotFound(ex)) { }
        await client.ApplyAsync(ApplyConfiguration.FromUnstructured(snapshot), new ApplyOptions { FieldManager = manager }, ct);
        return EcosystemProjectionStatus.Applied;
    }

    public static VolumeSnapshotObservation InspectVolumeSnapshot(UnstructuredObject snapshot)
    {
        var status = snapshot.Content["status"];
        return new(status?["readyToUse"]?.GetValue<bool>(), status?["restoreSize"]?.GetValue<string>(),
            status?["error"]?["message"]?.GetValue<string>());
    }
}
