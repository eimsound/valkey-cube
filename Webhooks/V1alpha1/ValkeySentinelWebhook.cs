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

using ValkeySentinel = global::ValkeyCube.Api.V1alpha1.ValkeySentinel;

/// <summary>
/// Validating admission webhook for <see cref="ValkeySentinel"/> (CREATE and UPDATE).
/// </summary>
[KubebuilderWebhook(
    Path = "/validate-valkey-valkey-cube-io-v1alpha1-valkeysentinel",
    Mutating = false,
    FailurePolicy = "fail",
    SideEffects = "None",
    Groups = ["valkey.valkey-cube.io"],
    Resources = ["valkeysentinels"],
    Verbs = ["create", "update"],
    Versions = ["v1alpha1"],
    Name = "vvalkeysentinel-v1alpha1.valkey.valkey-cube.io",
    AdmissionReviewVersions = ["v1"])]
public sealed partial class ValkeySentinelWebhook : ICustomValidator<ValkeySentinel>
{
    private readonly ILogger<ValkeySentinelWebhook> _logger;

    public ValkeySentinelWebhook(ILogger<ValkeySentinelWebhook>? logger = null)
    {
        _logger = logger ?? NullLogger<ValkeySentinelWebhook>.Instance;
    }

    public static void SetupWebhookWithManager(IManager mgr)
    {
        ArgumentNullException.ThrowIfNull(mgr);

        var webhook = new ValkeySentinelWebhook(mgr.LoggerFactory.CreateLogger<ValkeySentinelWebhook>());
        var builder = Ctrl.NewWebhookManagedBy<ValkeySentinel>(mgr);
        builder.WithValidator(webhook);
        // +kubebuilder:scaffold:admission
        builder.Complete();
    }

    public Task<IReadOnlyList<string>?> ValidateCreateAsync(ValkeySentinel obj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(obj);
        _logger.LogInformation("Validating create for ValkeySentinel {Name}", obj.Metadata?.Name);

        ValidateCommon(obj);
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    public Task<IReadOnlyList<string>?> ValidateUpdateAsync(ValkeySentinel oldObj, ValkeySentinel newObj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(oldObj);
        ArgumentNullException.ThrowIfNull(newObj);
        _logger.LogInformation("Validating update for ValkeySentinel {Name}", newObj.Metadata?.Name);

        if (ValkeyAdmissionRules.IsFinalizerUpdate(oldObj, newObj)) return Task.FromResult<IReadOnlyList<string>?>(null);
        ValidateCommon(newObj);
        ValkeyAdmissionRules.ValidatePersistenceUpdate(oldObj.Spec.Persistence, newObj.Spec.Persistence);

        if (!string.Equals(oldObj.Spec.PrimaryName, newObj.Spec.PrimaryName, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("spec.primaryName is immutable after creation.");
        }

        if (!string.Equals(oldObj.Spec.Bootstrap?.RestoreName, newObj.Spec.Bootstrap?.RestoreName, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("spec.bootstrap.restoreName is immutable after creation.");
        }

        ValkeyAdmissionRules.ValidateRetentionNoEscalationDuringOperation(
            oldObj.Spec.Storage?.RetentionPolicy,
            newObj.Spec.Storage?.RetentionPolicy,
            oldObj.Status?.Operation,
            "spec.storage.retentionPolicy");

        ValkeyAdmissionRules.ValidateRetentionNoEscalationDuringOperation(
            oldObj.Spec.SentinelStorage?.RetentionPolicy ?? oldObj.Spec.Storage?.RetentionPolicy,
            newObj.Spec.SentinelStorage?.RetentionPolicy ?? newObj.Spec.Storage?.RetentionPolicy,
            oldObj.Status?.Operation,
            "spec.sentinelStorage.retentionPolicy");

        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    public Task<IReadOnlyList<string>?> ValidateDeleteAsync(ValkeySentinel obj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(obj);
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    private static void ValidateCommon(ValkeySentinel obj)
    {
        ValkeyAdmissionRules.ValidateClusterNameBudget(obj.Metadata?.Name, isCluster: false);

        if (string.IsNullOrWhiteSpace(obj.Spec.PrimaryName))
        {
            throw new InvalidOperationException("spec.primaryName must not be empty.");
        }

        if (obj.Spec.DataReplicas < 1)
        {
            throw new InvalidOperationException("spec.dataReplicas must be at least 1 for HA failover.");
        }

        if (obj.Spec.ReadReplicas < 0)
        {
            throw new InvalidOperationException("spec.readReplicas must be non-negative.");
        }

        if (obj.Spec.SentinelReplicas < 3 || obj.Spec.SentinelReplicas % 2 == 0)
        {
            throw new InvalidOperationException("spec.sentinelReplicas must be an odd number >= 3.");
        }

        var majority = (obj.Spec.SentinelReplicas / 2) + 1;
        if (obj.Spec.Quorum < majority || obj.Spec.Quorum > obj.Spec.SentinelReplicas)
        {
            throw new InvalidOperationException(
                $"spec.quorum ({obj.Spec.Quorum}) must be within [{majority}, {obj.Spec.SentinelReplicas}].");
        }

        ValkeyAdmissionRules.ValidateQuantity((obj.Spec.Storage ?? new()).Size, "spec.storage.size");
        if (obj.Spec.SentinelStorage != null) ValkeyAdmissionRules.ValidateQuantity(obj.Spec.SentinelStorage.Size, "spec.sentinelStorage.size");
        ValkeyAdmissionRules.ValidateWorkloadLabels(obj.Metadata?.Labels, obj.Spec.Pod, obj.Spec.Metrics, obj.Spec.SentinelPod);
        ValkeyAdmissionRules.ValidateValkey92Image((obj.Spec.Pod ?? new()).Image, "spec.pod.image");
        if (obj.Spec.SentinelPod is not null)
        {
            ValkeyAdmissionRules.ValidateValkey92Image(obj.Spec.SentinelPod.Image, "spec.sentinelPod.image");
        }

        ValkeyAdmissionRules.ValidateTlsSpec(obj.Spec.Tls, "spec.tls");
        ValkeyAdmissionRules.ValidatePersistenceSpec(obj.Spec.Persistence);
        ValkeyAdmissionRules.ValidateDataConfig(obj.Spec.Config, "spec.config");
        ValkeyAdmissionRules.ValidatePlacement(obj.Spec.Placement);
        ValkeyAdmissionRules.ValidateSentinelConfig(obj.Spec.SentinelConfig, "spec.sentinelConfig");
    }
}
