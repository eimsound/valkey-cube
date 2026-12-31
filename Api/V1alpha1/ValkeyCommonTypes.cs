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
using ValkeyCube.Storage;

namespace ValkeyCube.Api.V1alpha1;

public static class ValkeyTargetKinds
{
    public const string ValkeyCluster = "ValkeyCluster";
    public const string ValkeySentinel = "ValkeySentinel";
}

public static class ValkeyRetentionPolicies
{
    public const string Retain = "Retain";
    public const string Delete = "Delete";
}

public static class ValkeyReaderScaleModes
{
    public const string Fixed = "Fixed";
    public const string HpaDelegated = "HpaDelegated";
}

public static class ValkeyAccessModes
{
    public const string ReadWriteOncePod = "ReadWriteOncePod";
    public const string ReadWriteOnce = "ReadWriteOnce";
}

public static class ValkeyBackupMethods
{
    public const string Rdb = "Rdb";
    public const string VolumeSnapshot = "VolumeSnapshot";
}

public static class ValkeyOperationPhases
{
    public const string Pending = "Pending";
    public const string Preparing = "Preparing";
    public const string Dispatched = "Dispatched";
    public const string Verifying = "Verifying";
    public const string CoolingDown = "CoolingDown";
    public const string Succeeded = "Succeeded";
    public const string Failed = "Failed";
    public const string Blocked = "Blocked";
}

/// <summary>
/// Immutable same-namespace reference to either a ValkeyCluster or a ValkeySentinel.
/// </summary>
public sealed partial class ValkeyTargetReference
{
    [JsonPropertyName("kind")]
    [KubebuilderValidation(Required = true, EnumValues = [ValkeyTargetKinds.ValkeyCluster, ValkeyTargetKinds.ValkeySentinel])]
    public string Kind { get; set; } = ValkeyTargetKinds.ValkeyCluster;

    [JsonPropertyName("name")]
    [KubebuilderValidation(Required = true, MinLength = 1, MaxLength = 253, Pattern = "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")]
    public string Name { get; set; } = string.Empty;
}

/// <summary>
/// Reference to a key inside a same-namespace Kubernetes Secret.
/// </summary>
public sealed partial class SecretKeyReference
{
    [JsonPropertyName("name")]
    [KubebuilderValidation(Required = true, MinLength = 1, MaxLength = 253)]
    public string Name { get; set; } = string.Empty;

    [JsonPropertyName("key")]
    [KubebuilderDefault("password")]
    [KubebuilderValidation(MinLength = 1, MaxLength = 253)]
    public string Key { get; set; } = "password";
}

/// <summary>
/// CPU and memory resource requests and limits expressed as Kubernetes quantity strings (e.g. "500m", "2Gi").
/// </summary>
public sealed partial class ValkeyResourceRequirements
{
    [JsonPropertyName("requests")]
    [KubebuilderValidation(MaxProperties = 16)]
    public Dictionary<string, string>? Requests { get; set; }

    [JsonPropertyName("limits")]
    [KubebuilderValidation(MaxProperties = 16)]
    public Dictionary<string, string>? Limits { get; set; }
}

/// <summary>
/// Pod container image, pull policy, and resource requests/limits.
/// </summary>
public sealed partial class ValkeyPodSpec
{
    [JsonPropertyName("image")]
    [KubebuilderDefault("valkey/valkey:9.2.2")]
    [KubebuilderValidation(MinLength = 1, MaxLength = 512)]
    public string Image { get; set; } = "valkey/valkey:9.2.2";

    [JsonPropertyName("imagePullPolicy")]
    [KubebuilderDefault("IfNotPresent")]
    [KubebuilderValidation(EnumValues = ["Always", "IfNotPresent", "Never"])]
    public string ImagePullPolicy { get; set; } = "IfNotPresent";

    [JsonPropertyName("imagePullSecrets")]
    [KubebuilderValidation(MaxItems = 16)]
    public List<string>? ImagePullSecrets { get; set; }

    [JsonPropertyName("resources")]
    public ValkeyResourceRequirements? Resources { get; set; }

    [JsonPropertyName("podAnnotations")]
    [KubebuilderValidation(MaxProperties = 64)]
    public Dictionary<string, string>? PodAnnotations { get; set; }

    [JsonPropertyName("podLabels")]
    [KubebuilderValidation(MaxProperties = 64)]
    public Dictionary<string, string>? PodLabels { get; set; }
}

/// <summary>
/// PVC retention policy across destructive lifecycle transitions (P06: Retain by default).
/// </summary>
public sealed partial class ValkeyPvcRetentionPolicy
{
    [JsonPropertyName("whenScaled")]
    [KubebuilderDefault(ValkeyRetentionPolicies.Retain)]
    [KubebuilderValidation(EnumValues = [ValkeyRetentionPolicies.Retain, ValkeyRetentionPolicies.Delete])]
    public string WhenScaled { get; set; } = ValkeyRetentionPolicies.Retain;

    [JsonPropertyName("whenDeleted")]
    [KubebuilderDefault(ValkeyRetentionPolicies.Retain)]
    [KubebuilderValidation(EnumValues = [ValkeyRetentionPolicies.Retain, ValkeyRetentionPolicies.Delete])]
    public string WhenDeleted { get; set; } = ValkeyRetentionPolicies.Retain;

    [JsonPropertyName("whenReplaced")]
    [KubebuilderDefault(ValkeyRetentionPolicies.Retain)]
    [KubebuilderValidation(EnumValues = [ValkeyRetentionPolicies.Retain, ValkeyRetentionPolicies.Delete])]
    public string WhenReplaced { get; set; } = ValkeyRetentionPolicies.Retain;
}

/// <summary>
/// Persistent volume settings for stateful data or sentinel nodes.
/// </summary>
public sealed partial class ValkeyStorageSpec
{
    [JsonPropertyName("storageClassName")]
    [KubebuilderValidation(MaxLength = 253)]
    public string? StorageClassName { get; set; }

    [JsonPropertyName("size")]
    [KubebuilderDefault("10Gi")]
    [KubebuilderValidation(MinLength = 2, MaxLength = 32, Pattern = "^[0-9]+(Ki|Mi|Gi|Ti|Pi|Ei|K|M|G|T|P|E)?$")]
    public string Size { get; set; } = "10Gi";

    [JsonPropertyName("accessMode")]
    [KubebuilderDefault(ValkeyAccessModes.ReadWriteOncePod)]
    [KubebuilderValidation(EnumValues = [ValkeyAccessModes.ReadWriteOncePod, ValkeyAccessModes.ReadWriteOnce])]
    public string AccessMode { get; set; } = ValkeyAccessModes.ReadWriteOncePod;

    // +kubebuilder:default={}
    [JsonPropertyName("retentionPolicy")]
    public ValkeyPvcRetentionPolicy RetentionPolicy { get; set; } = new();
}

/// <summary>
/// Valkey on-disk persistence settings (AOF and RDB save schedules).
/// </summary>
public sealed partial class ValkeyPersistenceSpec
{
    [JsonPropertyName("appendOnly")]
    [KubebuilderDefault(true)]
    public bool AppendOnly { get; set; } = true;

    [JsonPropertyName("appendFsync")]
    [KubebuilderDefault("everysec")]
    [KubebuilderValidation(EnumValues = ["always", "everysec", "no"])]
    public string AppendFsync { get; set; } = "everysec";

    /// <summary>
    /// RDB save schedule pairs (e.g. "900 1", "300 10"). An empty list explicitly disables automatic RDB saves.
    /// </summary>
    [JsonPropertyName("saveSchedules")]
    [KubebuilderValidation(MaxItems = 16)]
    public List<string>? SaveSchedules { get; set; }
}

/// <summary>
/// cert-manager Issuer/ClusterIssuer reference (P03).
/// </summary>
public sealed partial class ValkeyCertIssuerReference
{
    [JsonPropertyName("name")]
    [KubebuilderValidation(Required = true, MinLength = 1, MaxLength = 253)]
    public string Name { get; set; } = string.Empty;

    [JsonPropertyName("kind")]
    [KubebuilderDefault("Issuer")]
    [KubebuilderValidation(EnumValues = ["Issuer", "ClusterIssuer"])]
    public string Kind { get; set; } = "Issuer";

    [JsonPropertyName("group")]
    [KubebuilderDefault("cert-manager.io")]
    [KubebuilderValidation(MinLength = 1, MaxLength = 253)]
    public string Group { get; set; } = "cert-manager.io";
}

/// <summary>
/// TLS and mutual TLS configuration (P03: consumes standard Kubernetes TLS Secrets or cert-manager).
/// </summary>
public sealed partial class ValkeyTlsSpec
{
    [JsonPropertyName("enabled")]
    [KubebuilderDefault(true)]
    public bool Enabled { get; set; } = true;

    [JsonPropertyName("requireClientAuth")]
    [KubebuilderDefault(true)]
    public bool RequireClientAuth { get; set; } = true;

    /// <summary>
    /// Existing TLS Secret name (or target Secret name created via cert-manager when issuerRef is set).
    /// </summary>
    [JsonPropertyName("secretName")]
    [KubebuilderValidation(MaxLength = 253)]
    public string? SecretName { get; set; }

    [JsonPropertyName("issuerRef")]
    public ValkeyCertIssuerReference? IssuerRef { get; set; }

    /// <summary>
    /// Valkey 9.2+ tls-auto-reload-interval in seconds (applies to both valkey-server and valkey-sentinel).
    /// </summary>
    [JsonPropertyName("autoReloadIntervalSeconds")]
    [KubebuilderDefault(60)]
    [KubebuilderValidation(Minimum = 0, Maximum = 86400)]
    public int AutoReloadIntervalSeconds { get; set; } = 60;
}

/// <summary>
/// Optional Prometheus Operator ServiceMonitor settings (P03).
/// </summary>
public sealed partial class ValkeyServiceMonitorSpec
{
    [JsonPropertyName("enabled")]
    [KubebuilderDefault(false)]
    public bool Enabled { get; set; }

    [JsonPropertyName("interval")]
    [KubebuilderDefault("30s")]
    [KubebuilderValidation(MinLength = 2, MaxLength = 32)]
    public string Interval { get; set; } = "30s";

    [JsonPropertyName("scrapeTimeout")]
    [KubebuilderDefault("10s")]
    [KubebuilderValidation(MinLength = 2, MaxLength = 32)]
    public string ScrapeTimeout { get; set; } = "10s";

    [JsonPropertyName("additionalLabels")]
    [KubebuilderValidation(MaxProperties = 32)]
    public Dictionary<string, string>? AdditionalLabels { get; set; }
}

/// <summary>
/// Prometheus Exporter sidecar settings (P03: standard oliver006/redis_exporter).
/// </summary>
public sealed partial class ValkeyMetricsSpec
{
    [JsonPropertyName("enabled")]
    [KubebuilderDefault(false)]
    public bool Enabled { get; set; }

    [JsonPropertyName("image")]
    [KubebuilderDefault("oliver006/redis_exporter:v1.101.1")]
    [KubebuilderValidation(MinLength = 1, MaxLength = 512)]
    public string Image { get; set; } = "oliver006/redis_exporter:v1.101.1";

    /// <summary>
    /// Opt-in per-slot metrics (high cardinality: up to 5,461 series per shard).
    /// </summary>
    [JsonPropertyName("includeClusterSlotStats")]
    [KubebuilderDefault(false)]
    public bool IncludeClusterSlotStats { get; set; }

    [JsonPropertyName("resources")]
    public ValkeyResourceRequirements? Resources { get; set; }

    [JsonPropertyName("serviceMonitor")]
    public ValkeyServiceMonitorSpec? ServiceMonitor { get; set; }
}

/// <summary>
/// Primary auto-failback stability and anti-flapping thresholds (P01).
/// </summary>
public sealed partial class ValkeyFailbackSpec
{
    [JsonPropertyName("enabled")]
    [KubebuilderDefault(true)]
    public bool Enabled { get; set; } = true;

    [JsonPropertyName("stabilizationSeconds")]
    [KubebuilderDefault(300)]
    [KubebuilderValidation(Minimum = 30, Maximum = 86400)]
    public int StabilizationSeconds { get; set; } = 300;

    [JsonPropertyName("cooldownSeconds")]
    [KubebuilderDefault(900)]
    [KubebuilderValidation(Minimum = 60, Maximum = 86400)]
    public int CooldownSeconds { get; set; } = 900;

    [JsonPropertyName("maxLagBytes")]
    [KubebuilderDefault(1048576)]
    [KubebuilderValidation(Minimum = 0, Maximum = 1073741824)]
    public long MaxLagBytes { get; set; } = 1_048_576;

    [JsonPropertyName("maxAckAgeSeconds")]
    [KubebuilderDefault(2)]
    [KubebuilderValidation(Minimum = 1, Maximum = 60)]
    public int MaxAckAgeSeconds { get; set; } = 2;

    [JsonPropertyName("flapWindowSeconds")]
    [KubebuilderDefault(3600)]
    [KubebuilderValidation(Minimum = 300, Maximum = 86400)]
    public int FlapWindowSeconds { get; set; } = 3600;

    [JsonPropertyName("maxFlapsInWindow")]
    [KubebuilderDefault(2)]
    [KubebuilderValidation(Minimum = 1, Maximum = 20)]
    public int MaxFlapsInWindow { get; set; } = 2;
}

/// <summary>
/// Topology-aware scheduling and primary placement policy (P03).
/// </summary>
public sealed partial class ValkeyPlacementSpec
{
    [JsonPropertyName("topologyKey")]
    [KubebuilderDefault("topology.kubernetes.io/zone")]
    [KubebuilderValidation(MinLength = 1, MaxLength = 253)]
    public string TopologyKey { get; set; } = "topology.kubernetes.io/zone";

    [JsonPropertyName("preferredZones")]
    [KubebuilderValidation(MaxItems = 16, ListType = "set")]
    public List<string>? PreferredZones { get; set; }

    /// <summary>
    /// Enforces surviving quorum on single failure-domain loss, including intermediate reshard states.
    /// </summary>
    [JsonPropertyName("strictZoneQuorum")]
    [KubebuilderDefault(true)]
    public bool StrictZoneQuorum { get; set; } = true;

    [JsonPropertyName("spreadMaxSkew")]
    [KubebuilderDefault(1)]
    [KubebuilderValidation(Minimum = 1, Maximum = 10)]
    public int SpreadMaxSkew { get; set; } = 1;

    [JsonPropertyName("nodeSelector")]
    [KubebuilderValidation(MaxProperties = 64)]
    public Dictionary<string, string>? NodeSelector { get; set; }

    [JsonPropertyName("tolerations")]
    [KubebuilderValidation(MaxItems = 32)]
    public List<V1Toleration>? Tolerations { get; set; }

    [JsonPropertyName("priorityClassName")]
    [KubebuilderValidation(MaxLength = 253)]
    public string? PriorityClassName { get; set; }

    // +kubebuilder:default={}
    [JsonPropertyName("failback")]
    public ValkeyFailbackSpec Failback { get; set; } = new();
}

/// <summary>
/// Maintenance pause gate (P05: pauses planned mutations while keeping observation active).
/// </summary>
public sealed partial class ValkeyMaintenanceSpec
{
    [JsonPropertyName("paused")]
    [KubebuilderDefault(false)]
    public bool Paused { get; set; }

    [JsonPropertyName("reason")]
    [KubebuilderValidation(MaxLength = 256)]
    public string? Reason { get; set; }
}

/// <summary>
/// Immutable bootstrap gate binding a brand-new cluster/sentinel to a ValkeyRestore before empty init.
/// </summary>
public sealed partial class ValkeyBootstrapSpec
{
    [JsonPropertyName("restoreName")]
    [KubebuilderValidation(Required = true, MinLength = 1, MaxLength = 253, Pattern = "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")]
    public string RestoreName { get; set; } = string.Empty;
}

/// <summary>
/// Horizontal shard autoscaling settings for ValkeyCluster (P03/P05).
/// </summary>
[KubebuilderXValidation(
    Rule = "self.minShards <= self.maxShards",
    Message = "minShards must be less than or equal to maxShards")]
[KubebuilderXValidation(
    Rule = "self.memoryScaleInPercent < self.memoryScaleOutPercent",
    Message = "memoryScaleInPercent must be strictly less than memoryScaleOutPercent")]
public sealed partial class ValkeyShardAutoscalingSpec
{
    [JsonPropertyName("enabled")]
    [KubebuilderDefault(false)]
    public bool Enabled { get; set; }

    [JsonPropertyName("minShards")]
    [KubebuilderDefault(3)]
    [KubebuilderValidation(Minimum = 3, Maximum = 1000)]
    public int MinShards { get; set; } = 3;

    [JsonPropertyName("maxShards")]
    [KubebuilderDefault(12)]
    [KubebuilderValidation(Minimum = 3, Maximum = 1000)]
    public int MaxShards { get; set; } = 12;

    [JsonPropertyName("memoryScaleOutPercent")]
    [KubebuilderDefault(75)]
    [KubebuilderValidation(Minimum = 50, Maximum = 95)]
    public int MemoryScaleOutPercent { get; set; } = 75;

    [JsonPropertyName("memoryScaleInPercent")]
    [KubebuilderDefault(35)]
    [KubebuilderValidation(Minimum = 10, Maximum = 60)]
    public int MemoryScaleInPercent { get; set; } = 35;

    [JsonPropertyName("cpuScaleOutPercent")]
    [KubebuilderDefault(80)]
    [KubebuilderValidation(Minimum = 50, Maximum = 95)]
    public int CpuScaleOutPercent { get; set; } = 80;

    [JsonPropertyName("targetMemoryUtilizationPercent")]
    [KubebuilderDefault(70)]
    [KubebuilderValidation(Minimum = 40, Maximum = 85)]
    public int TargetMemoryUtilizationPercent { get; set; } = 70;

    [JsonPropertyName("scaleOutStabilizationSeconds")]
    [KubebuilderDefault(600)]
    [KubebuilderValidation(Minimum = 60, Maximum = 86400)]
    public int ScaleOutStabilizationSeconds { get; set; } = 600;

    [JsonPropertyName("scaleInStabilizationSeconds")]
    [KubebuilderDefault(3600)]
    [KubebuilderValidation(Minimum = 300, Maximum = 86400)]
    public int ScaleInStabilizationSeconds { get; set; } = 3600;

    [JsonPropertyName("cooldownSeconds")]
    [KubebuilderDefault(1800)]
    [KubebuilderValidation(Minimum = 300, Maximum = 86400)]
    public int CooldownSeconds { get; set; } = 1800;

    /// <summary>
    /// Opt-in flag required before the autoscaler may automatically remove shards.
    /// </summary>
    [JsonPropertyName("allowAutomaticScaleIn")]
    [KubebuilderDefault(false)]
    public bool AllowAutomaticScaleIn { get; set; }
}

/// <summary>
/// S3-compatible object storage destination for RDB backups and restores.
/// </summary>
public sealed partial class ValkeyS3DestinationSpec
{
    [JsonPropertyName("bucket")]
    [KubebuilderValidation(Required = true, MinLength = 3, MaxLength = 255)]
    public string Bucket { get; set; } = string.Empty;

    [JsonPropertyName("prefix")]
    [KubebuilderValidation(MaxLength = 512)]
    public string? Prefix { get; set; }

    [JsonPropertyName("endpoint")]
    [KubebuilderValidation(MaxLength = 512)]
    public string? Endpoint { get; set; }

    [JsonPropertyName("region")]
    [KubebuilderDefault("us-east-1")]
    [KubebuilderValidation(MinLength = 1, MaxLength = 64)]
    public string Region { get; set; } = "us-east-1";

    [JsonPropertyName("forcePathStyle")]
    [KubebuilderDefault(false)]
    public bool ForcePathStyle { get; set; }

    [JsonPropertyName("credentialsSecretName")]
    [KubebuilderValidation(MaxLength = 253)]
    public string? CredentialsSecretName { get; set; }
}

/// <summary>
/// Physical CSI VolumeSnapshot backup settings (P03).
/// </summary>
public sealed partial class ValkeyVolumeSnapshotDestinationSpec
{
    [JsonPropertyName("volumeSnapshotClassName")]
    [KubebuilderValidation(MaxLength = 253)]
    public string? VolumeSnapshotClassName { get; set; }

    /// <summary>
    /// Optional S3 export performed from an isolated clone of the snapshot.
    /// </summary>
    [JsonPropertyName("exportCloneToS3")]
    public ValkeyS3DestinationSpec? ExportCloneToS3 { get; set; }
}

/// <summary>
/// Spool storage settings for the 3-step Backup Job (capture -> valkey-check-rdb -> upload).
/// </summary>
public sealed partial class ValkeyBackupSpoolSpec
{
    [JsonPropertyName("storageType")]
    [KubebuilderDefault("EmptyDir")]
    [KubebuilderValidation(EnumValues = ["EmptyDir", "EphemeralPvc"])]
    public string StorageType { get; set; } = "EmptyDir";

    [JsonPropertyName("sizeLimit")]
    [KubebuilderDefault("20Gi")]
    [KubebuilderValidation(MinLength = 2, MaxLength = 32, Pattern = "^[0-9]+(Ki|Mi|Gi|Ti|Pi|Ei|K|M|G|T|P|E)?$")]
    public string SizeLimit { get; set; } = "20Gi";

    [JsonPropertyName("storageClassName")]
    [KubebuilderValidation(MaxLength = 253)]
    public string? StorageClassName { get; set; }

    /// <summary>
    /// Hard byte ceiling enforced by valkey-tool before every write during capture.
    /// </summary>
    [JsonPropertyName("maxBytes")]
    [KubebuilderValidation(Minimum = 1048576)]
    public long? MaxBytes { get; set; }
}

/// <summary>
/// Combined destination settings for ValkeyBackup.
/// </summary>
public sealed partial class ValkeyBackupDestinationSpec
{
    internal string? InvalidEndpointField()
    {
        if (!S3Validation.TryEndpoint(S3?.Endpoint, out _)) return "s3.endpoint";
        if (!S3Validation.TryEndpoint(VolumeSnapshot?.ExportCloneToS3?.Endpoint, out _))
            return "volumeSnapshot.exportCloneToS3.endpoint";
        return null;
    }

    [JsonPropertyName("s3")]
    public ValkeyS3DestinationSpec? S3 { get; set; }

    [JsonPropertyName("volumeSnapshot")]
    public ValkeyVolumeSnapshotDestinationSpec? VolumeSnapshot { get; set; }

    [JsonPropertyName("spool")]
    public ValkeyBackupSpoolSpec? Spool { get; set; }
}

/// <summary>
/// Bounded, atomic per-cluster operation checkpoint persisted via resourceVersion CAS exclusively by DP6.
/// </summary>
public sealed partial class ValkeyOperationRecord
{
    [JsonPropertyName("id")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? Id { get; set; }

    [JsonPropertyName("kind")]
    [KubebuilderValidation(EnumValues = [
        "Bootstrap", "RollingUpgrade", "Failback", "ShardScaleOut", "ShardScaleIn",
        "ReaderScale", "ConfigSync", "AclSync", "BackupBarrier", "Restore", "Recovery"])]
    public string? Kind { get; set; }

    [JsonPropertyName("phase")]
    [KubebuilderValidation(EnumValues = [
        ValkeyOperationPhases.Pending, ValkeyOperationPhases.Preparing, ValkeyOperationPhases.Dispatched,
        ValkeyOperationPhases.Verifying, ValkeyOperationPhases.CoolingDown, ValkeyOperationPhases.Succeeded,
        ValkeyOperationPhases.Failed, ValkeyOperationPhases.Blocked])]
    public string? Phase { get; set; }

    [JsonPropertyName("requestUid")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? RequestUid { get; set; }

    [JsonPropertyName("requestGeneration")]
    public long? RequestGeneration { get; set; }

    [JsonPropertyName("targetUid")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? TargetUid { get; set; }

    [JsonPropertyName("currentStepId")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? CurrentStepId { get; set; }

    [JsonPropertyName("sourceMember")]
    [KubebuilderValidation(MaxLength = 128)]
    public string? SourceMember { get; set; }

    [JsonPropertyName("sourceNativeId")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? SourceNativeId { get; set; }

    [JsonPropertyName("targetMember")]
    [KubebuilderValidation(MaxLength = 128)]
    public string? TargetMember { get; set; }

    [JsonPropertyName("targetNativeId")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? TargetNativeId { get; set; }

    [JsonPropertyName("expectedEpoch")]
    public long? ExpectedEpoch { get; set; }

    [JsonPropertyName("slotRanges")]
    [KubebuilderValidation(MaxItems = 32)]
    public List<string>? SlotRanges { get; set; }

    [JsonPropertyName("planDigest")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? PlanDigest { get; set; }

    [JsonPropertyName("attempt")]
    public int? Attempt { get; set; }

    [JsonPropertyName("startedAt")]
    public DateTime? StartedAt { get; set; }

    [JsonPropertyName("updatedAt")]
    public DateTime? UpdatedAt { get; set; }

    [JsonPropertyName("deadlineAt")]
    public DateTime? DeadlineAt { get; set; }

    [JsonPropertyName("message")]
    [KubebuilderValidation(MaxLength = 512)]
    public string? Message { get; set; }
}

/// <summary>
/// Durable inventory entry mapping a logical Valkey member to its Pod, PVC, incarnation, and native identity.
/// </summary>
public sealed partial class ValkeyMemberRecord
{
    [JsonPropertyName("name")]
    [KubebuilderValidation(Required = true, MinLength = 1, MaxLength = 128)]
    public string Name { get; set; } = string.Empty;

    [JsonPropertyName("tier")]
    [KubebuilderValidation(EnumValues = ["Core", "Reader", "Sentinel"])]
    public string? Tier { get; set; }

    [JsonPropertyName("shardId")]
    public int? ShardId { get; set; }

    [JsonPropertyName("memberId")]
    public int? MemberId { get; set; }

    [JsonPropertyName("incarnation")]
    public int? Incarnation { get; set; }

    [JsonPropertyName("podUid")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? PodUid { get; set; }

    [JsonPropertyName("pvcName")]
    [KubebuilderValidation(MaxLength = 128)]
    public string? PvcName { get; set; }

    [JsonPropertyName("pvcUid")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? PvcUid { get; set; }

    [JsonPropertyName("nativeId")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? NativeId { get; set; }

    [JsonPropertyName("runId")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? RunId { get; set; }

    [JsonPropertyName("observedRole")]
    [KubebuilderValidation(EnumValues = ["Primary", "Replica", "Sentinel", "Unknown"])]
    public string? ObservedRole { get; set; }

    [JsonPropertyName("zone")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? Zone { get; set; }

    [JsonPropertyName("ready")]
    public bool? Ready { get; set; }
}
