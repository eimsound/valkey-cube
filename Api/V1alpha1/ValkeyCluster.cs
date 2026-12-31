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
/// Defines the desired state of a sharded <see cref="ValkeyCluster"/> (Valkey 9.2+).
/// </summary>
[KubebuilderXValidation(
    Rule = "!has(self.shardAutoscaling) || (self.shardAutoscaling.maxShards > 0 && self.readersPerShard <= 2048 / self.shardAutoscaling.maxShards - 1 - self.replicasPerShard)",
    Message = "maxShards * (1 + replicasPerShard + readersPerShard) must not exceed 2048")]
[KubebuilderXValidation(
    Rule = "self.shards > 0 && self.readersPerShard <= 2048 / self.shards - 1 - self.replicasPerShard",
    Message = "shards * (1 + replicasPerShard + readersPerShard) must not exceed 2048")]
[KubebuilderXValidation(
    Rule = "!has(oldSelf.bootstrap) && !has(self.bootstrap) || (has(oldSelf.bootstrap) && has(self.bootstrap) && self.bootstrap == oldSelf.bootstrap)",
    Message = "bootstrap is immutable after creation")]
public sealed partial class ValkeyClusterSpec
{
    /// <summary>
    /// Number of hash-slot shards (minimum 3 primaries for Valkey Cluster quorum).
    /// </summary>
    [JsonPropertyName("shards")]
    [KubebuilderDefault(3)]
    [KubebuilderValidation(Minimum = 3, Maximum = 1000)]
    public int Shards { get; set; } = 3;

    /// <summary>
    /// Core promotable HA replicas per shard.
    /// </summary>
    [JsonPropertyName("replicasPerShard")]
    [KubebuilderDefault(1)]
    [KubebuilderValidation(Minimum = 1, Maximum = 5)]
    public int ReplicasPerShard { get; set; } = 1;

    /// <summary>
    /// Number of non-promotable read-only replicas on each shard.
    /// </summary>
    [JsonPropertyName("readersPerShard")]
    [KubebuilderDefault(0)]
    [KubebuilderValidation(Minimum = 0)]
    public int ReadersPerShard { get; set; }

    internal bool FitsMemberLimit(int shards) =>
        shards > 0 && ReadersPerShard <= 2048L / shards - 1 - ReplicasPerShard;

    internal int DesiredReaders() => checked(Shards * ReadersPerShard);

    [JsonPropertyName("shardAutoscaling")]
    public ValkeyShardAutoscalingSpec? ShardAutoscaling { get; set; }

    // +kubebuilder:default={}
    [JsonPropertyName("pod")]
    public ValkeyPodSpec Pod { get; set; } = new();

    // +kubebuilder:default={}
    [JsonPropertyName("storage")]
    public ValkeyStorageSpec Storage { get; set; } = new();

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
    /// Allow-listed Valkey 9.2+ server configuration overrides.
    /// </summary>
    [JsonPropertyName("config")]
    [KubebuilderValidation(MaxProperties = 128)]
    public Dictionary<string, string>? Config { get; set; }
}

public sealed partial class ValkeyShardReaderStatus
{
    [JsonPropertyName("shardId")]
    [KubebuilderValidation(Required = true)]
    public int ShardId { get; set; }

    [JsonPropertyName("desiredReaders")]
    public int DesiredReaders { get; set; }

    [JsonPropertyName("currentReaders")]
    public int CurrentReaders { get; set; }

    [JsonPropertyName("readyReaders")]
    public int ReadyReaders { get; set; }
}

/// <summary>
/// Defines the observed state of <see cref="ValkeyCluster"/>. All fields are nullable for SSA partial status patches.
/// </summary>
public sealed partial class ValkeyClusterStatus
{
    [JsonPropertyName("coldBaseline")]
    public ValkeyColdBaseline? ColdBaseline { get; set; }

    [JsonPropertyName("coldRestart")]
    public ValkeyColdRestart? ColdRestart { get; set; }

    [JsonPropertyName("observedGeneration")]
    public long? ObservedGeneration { get; set; }

    [JsonPropertyName("phase")]
    [KubebuilderValidation(EnumValues = ["Bootstrapping", "Ready", "Progressing", "Degraded", "Paused", "RecoveryRequired", "Terminating"])]
    public string? Phase { get; set; }

    [JsonPropertyName("currentShards")]
    public int? CurrentShards { get; set; }

    [JsonPropertyName("readyShards")]
    public int? ReadyShards { get; set; }

    /// <summary>
    /// Total requested Readers across all desired shards.
    /// </summary>
    [JsonPropertyName("desiredReaders")]
    public int? DesiredReaders { get; set; }

    /// <summary>Non-terminating Reader Pods, including those pending removal.</summary>
    [JsonPropertyName("currentReaders")]
    public int? CurrentReaders { get; set; }

    /// <summary>Retained Readers verified to follow their own shard primary.</summary>
    [JsonPropertyName("readyReaders")]
    public int? ReadyReaders { get; set; }

    /// <summary>Desired shards with at least one ready Reader.</summary>
    [JsonPropertyName("shardsWithReadyReaders")]
    public int? ShardsWithReadyReaders { get; set; }

    [JsonPropertyName("readerCoverage")]
    [KubebuilderValidation(ListType = "map", ListMapKeys = ["shardId"], MaxItems = 2048)]
    public List<ValkeyShardReaderStatus>? ReaderCoverage { get; set; }

    [JsonPropertyName("nextShardId")]
    public int? NextShardId { get; set; }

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
    [KubebuilderValidation(ListType = "map", ListMapKeys = ["name"], MaxItems = 2048)]
    public List<ValkeyMemberRecord>? Members { get; set; }

    [JsonPropertyName("conditions")]
    [KubebuilderValidation(ListType = "map", ListMapKeys = ["type"], MaxItems = 32)]
    public List<V1Condition>? Conditions { get; set; }
}

/// <summary>
/// ValkeyCluster is the Schema for sharded Valkey 9.2+ clusters.
/// </summary>
// +genclient
// +kubebuilder:ac:generate=true
[KubebuilderObject(Root = true)]
[KubebuilderResource(
    Group = "valkey.valkey-cube.io",
    Version = "v1alpha1",
    Kind = "ValkeyCluster",
    Plural = "valkeyclusters",
    ShortNames = ["vkc"],
    Scope = ResourceScope.Namespaced)]
[KubebuilderSubresourceStatus]
[KubebuilderPrintColumn(Name = "Shards", Type = "integer", JsonPath = ".spec.shards")]
[KubebuilderPrintColumn(Name = "Replicas", Type = "integer", JsonPath = ".spec.replicasPerShard")]
[KubebuilderPrintColumn(Name = "ReadersPerShard", Type = "integer", JsonPath = ".spec.readersPerShard")]
[KubebuilderPrintColumn(Name = "Readers", Type = "integer", JsonPath = ".status.currentReaders")]
[KubebuilderPrintColumn(Name = "Phase", Type = "string", JsonPath = ".status.phase")]
[KubebuilderPrintColumn(Name = "Age", Type = "date", JsonPath = ".metadata.creationTimestamp")]
public partial class ValkeyCluster : CustomResource<ValkeyClusterSpec, ValkeyClusterStatus>
{
    public ValkeyCluster()
    {
        ApiVersion = GroupVersionInfo.GroupVersion.ApiVersion;
        Kind = "ValkeyCluster";
    }
}
