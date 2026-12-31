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
/// Defines the desired state of a self-contained primary-replica + Sentinel deployment (Valkey 9.2+).
/// </summary>
[KubebuilderXValidation(
    Rule = "self.sentinelReplicas % 2 == 1",
    Message = "sentinelReplicas must be an odd number")]
[KubebuilderXValidation(
    Rule = "self.quorum <= self.sentinelReplicas && self.quorum >= (self.sentinelReplicas / 2) + 1",
    Message = "quorum must be a strict majority of sentinelReplicas")]
[KubebuilderXValidation(
    Rule = "self.primaryName == oldSelf.primaryName",
    Message = "primaryName is immutable after creation")]
[KubebuilderXValidation(
    Rule = "!has(oldSelf.bootstrap) && !has(self.bootstrap) || (has(oldSelf.bootstrap) && has(self.bootstrap) && self.bootstrap == oldSelf.bootstrap)",
    Message = "bootstrap is immutable after creation")]
public sealed partial class ValkeySentinelSpec
{
    /// <summary>
    /// Monitored primary name registered with Sentinel. Immutable after creation.
    /// </summary>
    [JsonPropertyName("primaryName")]
    [KubebuilderDefault("mymaster")]
    [KubebuilderValidation(MinLength = 1, MaxLength = 63, Pattern = "^[a-zA-Z0-9._-]+$")]
    public string PrimaryName { get; set; } = "mymaster";

    /// <summary>
    /// Core promotable HA data replicas (excluding the primary; total core data nodes = 1 + dataReplicas).
    /// </summary>
    [JsonPropertyName("dataReplicas")]
    [KubebuilderDefault(2)]
    [KubebuilderValidation(Minimum = 1, Maximum = 7)]
    public int DataReplicas { get; set; } = 2;

    /// <summary>
    /// Total elastic read-only replica Pods (replica-priority 0; mapped to /scale).
    /// </summary>
    [JsonPropertyName("readReplicas")]
    [KubebuilderDefault(0)]
    [KubebuilderValidation(Minimum = 0, Maximum = 100)]
    public int ReadReplicas { get; set; }

    [JsonPropertyName("readerScaleMode")]
    [KubebuilderDefault(ValkeyReaderScaleModes.Fixed)]
    [KubebuilderValidation(EnumValues = [ValkeyReaderScaleModes.Fixed, ValkeyReaderScaleModes.HpaDelegated])]
    public string ReaderScaleMode { get; set; } = ValkeyReaderScaleModes.Fixed;

    /// <summary>
    /// Number of Sentinel voter Pods (must be odd, minimum 3).
    /// </summary>
    [JsonPropertyName("sentinelReplicas")]
    [KubebuilderDefault(3)]
    [KubebuilderValidation(Minimum = 3, Maximum = 9)]
    public int SentinelReplicas { get; set; } = 3;

    /// <summary>
    /// Sentinel ODOWN quorum threshold (must be a strict majority of sentinelReplicas).
    /// </summary>
    [JsonPropertyName("quorum")]
    [KubebuilderDefault(2)]
    [KubebuilderValidation(Minimum = 2, Maximum = 9)]
    public int Quorum { get; set; } = 2;

    [JsonPropertyName("downAfterMilliseconds")]
    [KubebuilderDefault(5000)]
    [KubebuilderValidation(Minimum = 1000, Maximum = 300000)]
    public int DownAfterMilliseconds { get; set; } = 5000;

    [JsonPropertyName("failoverTimeoutMilliseconds")]
    [KubebuilderDefault(60000)]
    [KubebuilderValidation(Minimum = 5000, Maximum = 600000)]
    public int FailoverTimeoutMilliseconds { get; set; } = 60000;

    [JsonPropertyName("parallelSyncs")]
    [KubebuilderDefault(1)]
    [KubebuilderValidation(Minimum = 1, Maximum = 16)]
    public int ParallelSyncs { get; set; } = 1;

    // +kubebuilder:default={}
    [JsonPropertyName("pod")]
    public ValkeyPodSpec Pod { get; set; } = new();

    [JsonPropertyName("sentinelPod")]
    public ValkeyPodSpec? SentinelPod { get; set; }

    // +kubebuilder:default={}
    [JsonPropertyName("storage")]
    public ValkeyStorageSpec Storage { get; set; } = new();

    [JsonPropertyName("sentinelStorage")]
    public ValkeyStorageSpec? SentinelStorage { get; set; }

    // +kubebuilder:default={}
    [JsonPropertyName("persistence")]
    public ValkeyPersistenceSpec Persistence { get; set; } = new();

    // +kubebuilder:default={}
    [JsonPropertyName("tls")]
    public ValkeyTlsSpec Tls { get; set; } = new();

    // +kubebuilder:default={}
    [JsonPropertyName("metrics")]
    public ValkeyMetricsSpec Metrics { get; set; } = new();

    // +kubebuilder:default={}
    [JsonPropertyName("placement")]
    public ValkeyPlacementSpec Placement { get; set; } = new();

    // +kubebuilder:default={}
    [JsonPropertyName("maintenance")]
    public ValkeyMaintenanceSpec Maintenance { get; set; } = new();

    [JsonPropertyName("bootstrap")]
    public ValkeyBootstrapSpec? Bootstrap { get; set; }

    /// <summary>
    /// Allow-listed Valkey 9.2+ data-node configuration overrides.
    /// </summary>
    [JsonPropertyName("config")]
    [KubebuilderValidation(MaxProperties = 128)]
    public Dictionary<string, string>? Config { get; set; }

    /// <summary>
    /// Allow-listed Sentinel-specific configuration overrides.
    /// </summary>
    [JsonPropertyName("sentinelConfig")]
    [KubebuilderValidation(MaxProperties = 32)]
    public Dictionary<string, string>? SentinelConfig { get; set; }
}

/// <summary>
/// Defines the observed state of <see cref="ValkeySentinel"/>. All fields are nullable for SSA partial status patches.
/// </summary>
public sealed partial class ValkeySentinelStatus
{
    [JsonPropertyName("observedGeneration")]
    public long? ObservedGeneration { get; set; }

    [JsonPropertyName("phase")]
    [KubebuilderValidation(EnumValues = ["Pending", "Bootstrapping", "Ready", "Progressing", "Degraded", "Paused", "RecoveryRequired", "Terminating"])]
    public string? Phase { get; set; }

    [JsonPropertyName("currentPrimary")]
    [KubebuilderValidation(MaxLength = 128)]
    public string? CurrentPrimary { get; set; }

    [JsonPropertyName("readyDataNodes")]
    public int? ReadyDataNodes { get; set; }

    [JsonPropertyName("readySentinels")]
    public int? ReadySentinels { get; set; }

    [JsonPropertyName("readReplicas")]
    public int? ReadReplicas { get; set; }

    [JsonPropertyName("readyReadReplicas")]
    public int? ReadyReadReplicas { get; set; }

    [JsonPropertyName("readerSelector")]
    [KubebuilderValidation(MaxLength = 256)]
    public string? ReaderSelector { get; set; }

    [JsonPropertyName("nextMemberId")]
    public int? NextMemberId { get; set; }

    [JsonPropertyName("completedRestoreUid")]
    [KubebuilderValidation(MaxLength = 64)]
    public string? CompletedRestoreUid { get; set; }

    [JsonPropertyName("operation")]
    public ValkeyOperationRecord? Operation { get; set; }

    /// <summary>Last retryable topology failure per operation kind. These records never hold the operation lock.</summary>
    [JsonPropertyName("topologyRetries")]
    [KubebuilderValidation(ListType = "atomic", MaxItems = 16)]
    public List<ValkeyOperationRecord>? TopologyRetries { get; set; }

    [JsonPropertyName("members")]
    [KubebuilderValidation(ListType = "map", ListMapKeys = ["name"], MaxItems = 256)]
    public List<ValkeyMemberRecord>? Members { get; set; }

    [JsonPropertyName("conditions")]
    [KubebuilderValidation(ListType = "map", ListMapKeys = ["type"], MaxItems = 32)]
    public List<V1Condition>? Conditions { get; set; }
}

/// <summary>
/// ValkeySentinel is the Schema for self-contained Valkey 9.2+ primary-replica + Sentinel deployments.
/// </summary>
// +genclient
// +kubebuilder:ac:generate=true
[KubebuilderObject(Root = true)]
[KubebuilderResource(
    Group = "valkey.valkey-cube.io",
    Version = "v1alpha1",
    Kind = "ValkeySentinel",
    Plural = "valkeysentinels",
    ShortNames = ["vks"],
    Scope = ResourceScope.Namespaced)]
[KubebuilderSubresourceStatus]
[KubebuilderSubresourceScale(
    SpecReplicasPath = ".spec.readReplicas",
    StatusReplicasPath = ".status.readReplicas",
    LabelSelectorPath = ".status.readerSelector")]
[KubebuilderPrintColumn(Name = "DataNodes", Type = "integer", JsonPath = ".status.readyDataNodes")]
[KubebuilderPrintColumn(Name = "Sentinels", Type = "integer", JsonPath = ".status.readySentinels")]
[KubebuilderPrintColumn(Name = "Readers", Type = "integer", JsonPath = ".status.readReplicas")]
[KubebuilderPrintColumn(Name = "Phase", Type = "string", JsonPath = ".status.phase")]
[KubebuilderPrintColumn(Name = "Age", Type = "date", JsonPath = ".metadata.creationTimestamp")]
public partial class ValkeySentinel : CustomResource<ValkeySentinelSpec, ValkeySentinelStatus>
{
    public ValkeySentinel()
    {
        ApiVersion = GroupVersionInfo.GroupVersion.ApiVersion;
        Kind = "ValkeySentinel";
    }
}
