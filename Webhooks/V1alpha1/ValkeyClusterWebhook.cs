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
*/using ControllerRuntime;
using ControllerRuntime.Manager;
using ControllerRuntime.Webhook;
using KubeMachinery.Annotations;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace ValkeyCube.Webhooks.V1alpha1;

using ValkeyCluster = global::ValkeyCube.Api.V1alpha1.ValkeyCluster;

/// <summary>
/// Admission and/or conversion webhook handler for <see cref="ValkeyCluster"/>.
/// </summary>
[KubebuilderWebhook(
    Path = "/validate-valkey-valkey-cube-io-v1alpha1-valkeycluster",
    Mutating = false,
    FailurePolicy = "fail",
    SideEffects = "None",
    Groups = ["valkey.valkey-cube.io"],
    Resources = ["valkeyclusters"],
    Verbs = ["create", "update", "delete"],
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

        // TODO(user): fill in your validation logic upon object creation.
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    public Task<IReadOnlyList<string>?> ValidateUpdateAsync(ValkeyCluster oldObj, ValkeyCluster newObj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(oldObj);
        ArgumentNullException.ThrowIfNull(newObj);
        _logger.LogInformation("Validating update for ValkeyCluster {Name}", newObj.Metadata?.Name);

        // TODO(user): fill in your validation logic upon object update.
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    public Task<IReadOnlyList<string>?> ValidateDeleteAsync(ValkeyCluster obj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(obj);
        _logger.LogInformation("Validating delete for ValkeyCluster {Name}", obj.Metadata?.Name);

        // TODO(user): fill in your validation logic upon object deletion.
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }
}