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

using ValkeySentinel = global::ValkeyCube.Api.V1alpha1.ValkeySentinel;

/// <summary>
/// Admission and/or conversion webhook handler for <see cref="ValkeySentinel"/>.
/// </summary>
[KubebuilderWebhook(
    Path = "/validate-valkey-valkey-cube-io-v1alpha1-valkeysentinel",
    Mutating = false,
    FailurePolicy = "fail",
    SideEffects = "None",
    Groups = ["valkey.valkey-cube.io"],
    Resources = ["valkeysentinels"],
    Verbs = ["create", "update", "delete"],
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

        // TODO(user): fill in your validation logic upon object creation.
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    public Task<IReadOnlyList<string>?> ValidateUpdateAsync(ValkeySentinel oldObj, ValkeySentinel newObj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(oldObj);
        ArgumentNullException.ThrowIfNull(newObj);
        _logger.LogInformation("Validating update for ValkeySentinel {Name}", newObj.Metadata?.Name);

        // TODO(user): fill in your validation logic upon object update.
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    public Task<IReadOnlyList<string>?> ValidateDeleteAsync(ValkeySentinel obj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(obj);
        _logger.LogInformation("Validating delete for ValkeySentinel {Name}", obj.Metadata?.Name);

        // TODO(user): fill in your validation logic upon object deletion.
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }
}