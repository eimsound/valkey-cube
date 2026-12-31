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

using ControllerRuntime;
using ControllerRuntime.Manager;
using ControllerRuntime.Webhook;
using KubeMachinery.Annotations;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace ValkeyCube.Webhooks.V1alpha1;

using ValkeyCluster = global::ValkeyCube.Api.V1alpha1.ValkeyCluster;

/// <summary>
/// Validating admission webhook for <see cref="ValkeyCluster"/> (CREATE and UPDATE).
/// </summary>
[KubebuilderWebhook(
    Path = "/validate-valkey-valkey-cube-io-v1alpha1-valkeycluster",
    Mutating = false,
    FailurePolicy = "fail",
    SideEffects = "None",
    Groups = ["valkey.valkey-cube.io"],
    Resources = ["valkeyclusters"],
    Verbs = ["create", "update"],
    Versions = ["v1alpha1"],
    Name = "vvalkeycluster-v1alpha1.valkey.valkey-cube.io",
    AdmissionReviewVersions = ["v1"])]
public sealed partial class ValkeyClusterWebhook : ICustomValidator<ValkeyCluster>
{
    private readonly ILogger<ValkeyClusterWebhook> _logger;

    public ValkeyClusterWebhook(ILogger<ValkeyClusterWebhook>? logger = null)
    {
        _logger = logger ?? NullLogger<ValkeyClusterWebhook>.Instance;
    }

    public static void SetupWebhookWithManager(IManager mgr)
    {
        ArgumentNullException.ThrowIfNull(mgr);

        var webhook = new ValkeyClusterWebhook(mgr.LoggerFactory.CreateLogger<ValkeyClusterWebhook>());
        var builder = Ctrl.NewWebhookManagedBy<ValkeyCluster>(mgr);
        builder.WithValidator(webhook);
        // +kubebuilder:scaffold:admission
        builder.Complete();
    }

    public Task<IReadOnlyList<string>?> ValidateCreateAsync(ValkeyCluster obj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(obj);
        _logger.LogInformation("Validating create for ValkeyCluster {Name}", obj.Metadata?.Name);

        ValidateCommon(obj);
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    public Task<IReadOnlyList<string>?> ValidateUpdateAsync(ValkeyCluster oldObj, ValkeyCluster newObj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(oldObj);
        ArgumentNullException.ThrowIfNull(newObj);
        _logger.LogInformation("Validating update for ValkeyCluster {Name}", newObj.Metadata?.Name);

        if (ValkeyAdmissionRules.IsFinalizerUpdate(oldObj, newObj)) return Task.FromResult<IReadOnlyList<string>?>(null);
        ValidateCommon(newObj);
        ValkeyAdmissionRules.ValidatePersistenceUpdate(oldObj.Spec.Persistence, newObj.Spec.Persistence);

        if (!string.Equals(oldObj.Spec.Bootstrap?.RestoreName, newObj.Spec.Bootstrap?.RestoreName, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("spec.bootstrap.restoreName is immutable after creation.");
        }

        ValkeyAdmissionRules.ValidateRetentionNoEscalationDuringOperation(
            oldObj.Spec.Storage?.RetentionPolicy,
            newObj.Spec.Storage?.RetentionPolicy,
            oldObj.Status?.Operation,
            "spec.storage.retentionPolicy");

        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    public Task<IReadOnlyList<string>?> ValidateDeleteAsync(ValkeyCluster obj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(obj);
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    private static void ValidateCommon(ValkeyCluster obj)
    {
        ValkeyAdmissionRules.ValidateClusterNameBudget(obj.Metadata?.Name, isCluster: true);

        if (obj.Spec.Shards < 3)
        {
            throw new InvalidOperationException("spec.shards must be at least 3 for Valkey Cluster quorum.");
        }

        if (obj.Spec.ReplicasPerShard < 1)
        {
            throw new InvalidOperationException("spec.replicasPerShard must be at least 1 for HA failover.");
        }

        if (obj.Spec.ReadersPerShard < 0)
        {
            throw new InvalidOperationException("spec.readersPerShard must be non-negative.");
        }

        if (!obj.Spec.FitsMemberLimit(obj.Spec.Shards))
        {
            throw new InvalidOperationException("spec.shards * (1 + replicasPerShard + readersPerShard) must not exceed 2048.");
        }

        ValkeyAdmissionRules.ValidateQuantity((obj.Spec.Storage ?? new()).Size, "spec.storage.size");
        ValkeyAdmissionRules.ValidateWorkloadLabels(obj.Metadata?.Labels, obj.Spec.Pod, obj.Spec.Metrics);
        ValkeyAdmissionRules.ValidateValkey92Image((obj.Spec.Pod ?? new()).Image, "spec.pod.image");
        ValkeyAdmissionRules.ValidateTlsSpec(obj.Spec.Tls, "spec.tls");
        ValkeyAdmissionRules.ValidatePersistenceSpec(obj.Spec.Persistence);
        ValkeyAdmissionRules.ValidateDataConfig(obj.Spec.Config, "spec.config");
        ValkeyAdmissionRules.ValidatePlacement(obj.Spec.Placement, obj.Spec.Shards);

        var auto = obj.Spec.ShardAutoscaling;
        if (auto != null && !obj.Spec.FitsMemberLimit(auto.MaxShards))
            throw new InvalidOperationException("spec.shardAutoscaling.maxShards would exceed 2048 members.");
        if (auto is not null && auto.Enabled)
        {
            if (auto.MinShards < 3 || auto.MinShards > auto.MaxShards)
            {
                throw new InvalidOperationException("spec.shardAutoscaling must satisfy 3 <= minShards <= maxShards.");
            }

            if (auto.MemoryScaleInPercent >= auto.MemoryScaleOutPercent)
            {
                throw new InvalidOperationException("spec.shardAutoscaling.memoryScaleInPercent must be less than memoryScaleOutPercent.");
            }

            if (obj.Spec.Shards < auto.MinShards || obj.Spec.Shards > auto.MaxShards)
            {
                throw new InvalidOperationException(
                    $"spec.shards ({obj.Spec.Shards}) must fall within spec.shardAutoscaling bounds [{auto.MinShards}, {auto.MaxShards}].");
            }
        }
    }
}
