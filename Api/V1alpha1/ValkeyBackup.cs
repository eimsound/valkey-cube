/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

using System.Text.Json.Serialization;
using k8s.Models;
using KubeMachinery.Annotations;
using KubeMachinery.Schema;

namespace ValkeyCube.Api.V1alpha1;

/// <summary>
/// Immutable single backup execution against a ValkeyCluster or ValkeySentinel.
/// </summary>
[KubebuilderXValidation(
    Rule = "self == oldSelf",
    Message = "ValkeyBackup spec is immutable after creation")]
[KubebuilderXValidation(
    Rule = "(self.method == 'Rdb' && has(self.destination.s3)) || (self.method == 'VolumeSnapshot' && has(self.destination.volumeSnapshot))",
    Message = "destination must match the selected backup method (s3 for Rdb, volumeSnapshot for VolumeSnapshot)")]
public sealed partial class ValkeyBackupSpec
{
    [JsonPropertyName("targetRef")]
    [KubebuilderValidation(Required = true)]
    public ValkeyTargetReference TargetRef { get; set; } = new();

    [JsonPropertyName("method")]
    [KubebuilderDefault(ValkeyBackupMethods.Rdb)]
    [KubebuilderValidation(EnumValues = [ValkeyBackupMethods.Rdb, ValkeyBackupMethods.VolumeSnapshot])]
    public string Method { get; set; } = ValkeyBackupMethods.Rdb;

    [JsonPropertyName("consistencyClass")]
    [KubebuilderDefault("PerShardPointInTime")]
    [KubebuilderValidation(EnumValues = ["PerShardPointInTime", "CrashConsistentVolume"])]
    public string ConsistencyClass { get; set; } = "PerShardPointInTime";

    [JsonPropertyName("allowPrimaryFallback")]
    [KubebuilderDefault(false)]
    public bool AllowPrimaryFallback { get; set; }

    [JsonPropertyName("destination")]
    [KubebuilderValidation(Required = true)]
    public ValkeyBackupDestinationSpec Destination { get; set; } = new();

    [JsonPropertyName("ttlSeconds")]
    [KubebuilderValidation(Minimum = 3600)]
    public long? TtlSeconds { get; set; }

    [JsonPropertyName("artifactRetentionPolicy")]
    [KubebuilderDefault(ValkeyRetentionPolicies.Retain)]
    [KubebuilderValidation(EnumValues = [ValkeyRetentionPolicies.Retain, ValkeyRetentionPolicies.Delete])]
    public string ArtifactRetentionPolicy { get; set; } = ValkeyRetentionPolicies.Retain;
}

/// <summary>
/// Observed execution and verified artifact metadata of <see cref="ValkeyBackup"/>.
/// </summary>
public sealed partial class ValkeyBackupStatus
{
    [JsonPropertyName("observedGeneration")]
    public long? ObservedGeneration { get; set; }

    [JsonPropertyName("targetUid")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? TargetUid { get; set; }

    [JsonPropertyName("phase")]
    [KubebuilderValidation(EnumValues = ["Pending", "Running", "Verifying", "Uploading", "Succeeded", "Failed"])]
    public string? Phase { get; set; }

    [JsonPropertyName("backupId")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? BackupId { get; set; }

    [JsonPropertyName("valkeyVersion")]
    [KubebuilderValidation(MaxLength = 32)]
    public string? ValkeyVersion { get; set; }

    [JsonPropertyName("rdbFormat")]
    [KubebuilderValidation(MaxLength = 32)]
    public string? RdbFormat { get; set; }

    [JsonPropertyName("manifestPath")]
    [KubebuilderValidation(MaxLength = 1024)]
    public string? ManifestPath { get; set; }

    [JsonPropertyName("manifestSha256")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? ManifestSha256 { get; set; }

    [JsonPropertyName("totalBytes")]
    public long? TotalBytes { get; set; }

    [JsonPropertyName("shardCount")]
    public int? ShardCount { get; set; }

    [JsonPropertyName("jobName")]
    [KubebuilderValidation(MaxLength = 253)]
    public string? JobName { get; set; }

    [JsonPropertyName("startedAt")]
    public DateTime? StartedAt { get; set; }

    [JsonPropertyName("completedAt")]
    public DateTime? CompletedAt { get; set; }

    [JsonPropertyName("conditions")]
    [KubebuilderValidation(ListType = "map", ListMapKeys = ["type"], MaxItems = 16)]
    public List<V1Condition>? Conditions { get; set; }
}

/// <summary>
/// ValkeyBackup is the Schema for one-shot Valkey backups.
/// </summary>
// +genclient
// +kubebuilder:ac:generate=true
[KubebuilderObject(Root = true)]
[KubebuilderResource(
    Group = "valkey.valkey-cube.io",
    Version = "v1alpha1",
    Kind = "ValkeyBackup",
    Plural = "valkeybackups",
    ShortNames = ["vkb"],
    Scope = ResourceScope.Namespaced)]
[KubebuilderSubresourceStatus]
[KubebuilderPrintColumn(Name = "Target", Type = "string", JsonPath = ".spec.targetRef.name")]
[KubebuilderPrintColumn(Name = "Method", Type = "string", JsonPath = ".spec.method")]
[KubebuilderPrintColumn(Name = "Phase", Type = "string", JsonPath = ".status.phase")]
[KubebuilderPrintColumn(Name = "Bytes", Type = "integer", JsonPath = ".status.totalBytes")]
[KubebuilderPrintColumn(Name = "Age", Type = "date", JsonPath = ".metadata.creationTimestamp")]
public partial class ValkeyBackup : CustomResource<ValkeyBackupSpec, ValkeyBackupStatus>
{
    public ValkeyBackup()
    {
        ApiVersion = GroupVersionInfo.GroupVersion.ApiVersion;
        Kind = "ValkeyBackup";
    }
}
