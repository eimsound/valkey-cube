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
/// External S3 backup manifest location when restoring without an in-cluster ValkeyBackup object.
/// </summary>
public sealed partial class ValkeyExternalRestoreSourceSpec
{
    [JsonPropertyName("s3")]
    [KubebuilderValidation(Required = true)]
    public ValkeyS3DestinationSpec S3 { get; set; } = new();

    [JsonPropertyName("manifestKey")]
    [KubebuilderValidation(Required = true, MinLength = 1, MaxLength = 1024)]
    public string ManifestKey { get; set; } = string.Empty;
}

/// <summary>
/// Immutable one-shot restore request into a brand-new destination ValkeyCluster or ValkeySentinel.
/// </summary>
[KubebuilderXValidation(
    Rule = "self == oldSelf",
    Message = "ValkeyRestore spec is immutable after creation")]
[KubebuilderXValidation(
    Rule = "has(self.backupName) != has(self.externalSource)",
    Message = "exactly one of backupName or externalSource must be set")]
public sealed partial class ValkeyRestoreSpec
{
    /// <summary>
    /// Brand-new destination cluster/sentinel whose spec.bootstrap.restoreName references this restore.
    /// </summary>
    [JsonPropertyName("targetRef")]
    [KubebuilderValidation(Required = true)]
    public ValkeyTargetReference TargetRef { get; set; } = new();

    /// <summary>
    /// Same-namespace ValkeyBackup name to restore from (mutually exclusive with externalSource).
    /// </summary>
    [JsonPropertyName("backupName")]
    [KubebuilderValidation(MinLength = 1, MaxLength = 253, Pattern = "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")]
    public string? BackupName { get; set; }

    /// <summary>
    /// External S3 backup manifest source (mutually exclusive with backupName).
    /// </summary>
    [JsonPropertyName("externalSource")]
    public ValkeyExternalRestoreSourceSpec? ExternalSource { get; set; }

    [JsonPropertyName("expectedManifestSha256")]
    [KubebuilderValidation(MinLength = 64, MaxLength = 64, Pattern = "^[a-f0-9]{64}$")]
    public string? ExpectedManifestSha256 { get; set; }

    [JsonPropertyName("mode")]
    [KubebuilderDefault("BootstrapNewCluster")]
    [KubebuilderValidation(EnumValues = ["BootstrapNewCluster"])]
    public string Mode { get; set; } = "BootstrapNewCluster";

    [JsonPropertyName("spool")]
    public ValkeyBackupSpoolSpec? Spool { get; set; }
}

/// <summary>
/// Observed restore execution progress and verification metadata.
/// </summary>
public sealed partial class ValkeyRestoreStatus
{
    [JsonPropertyName("observedGeneration")]
    public long? ObservedGeneration { get; set; }

    [JsonPropertyName("targetUid")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? TargetUid { get; set; }

    [JsonPropertyName("sourceBackupUid")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? SourceBackupUid { get; set; }

    [JsonPropertyName("phase")]
    [KubebuilderValidation(EnumValues = ["Pending", "Validating", "Staging", "Reassembling", "Verifying", "Succeeded", "Failed"])]
    public string? Phase { get; set; }

    [JsonPropertyName("verifiedManifestSha256")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? VerifiedManifestSha256 { get; set; }

    [JsonPropertyName("startedAt")]
    public DateTime? StartedAt { get; set; }

    [JsonPropertyName("completedAt")]
    public DateTime? CompletedAt { get; set; }

    [JsonPropertyName("conditions")]
    [KubebuilderValidation(ListType = "map", ListMapKeys = ["type"], MaxItems = 16)]
    public List<V1Condition>? Conditions { get; set; }
}

/// <summary>
/// ValkeyRestore is the Schema for isolated cold restores into a new destination cluster/sentinel.
/// </summary>
// +genclient
// +kubebuilder:ac:generate=true
[KubebuilderObject(Root = true)]
[KubebuilderResource(
    Group = "valkey.valkey-cube.io",
    Version = "v1alpha1",
    Kind = "ValkeyRestore",
    Plural = "valkeyrestores",
    ShortNames = ["vkr"],
    Scope = ResourceScope.Namespaced)]
[KubebuilderSubresourceStatus]
[KubebuilderPrintColumn(Name = "Target", Type = "string", JsonPath = ".spec.targetRef.name")]
[KubebuilderPrintColumn(Name = "Backup", Type = "string", JsonPath = ".spec.backupName")]
[KubebuilderPrintColumn(Name = "Phase", Type = "string", JsonPath = ".status.phase")]
[KubebuilderPrintColumn(Name = "Age", Type = "date", JsonPath = ".metadata.creationTimestamp")]
public partial class ValkeyRestore : CustomResource<ValkeyRestoreSpec, ValkeyRestoreStatus>
{
    public ValkeyRestore()
    {
        ApiVersion = GroupVersionInfo.GroupVersion.ApiVersion;
        Kind = "ValkeyRestore";
    }
}
