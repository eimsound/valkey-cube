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

using ValkeyUser = global::ValkeyCube.Api.V1alpha1.ValkeyUser;

/// <summary>
/// Validating admission webhook for <see cref="ValkeyUser"/> (CREATE and UPDATE).
/// </summary>
[KubebuilderWebhook(
    Path = "/validate-valkey-valkey-cube-io-v1alpha1-valkeyuser",
    Mutating = false,
    FailurePolicy = "fail",
    SideEffects = "None",
    Groups = ["valkey.valkey-cube.io"],
    Resources = ["valkeyusers"],
    Verbs = ["create", "update"],
    Versions = ["v1alpha1"],
    Name = "vvalkeyuser-v1alpha1.valkey.valkey-cube.io",
    AdmissionReviewVersions = ["v1"])]
public sealed partial class ValkeyUserWebhook : ICustomValidator<ValkeyUser>
{
    private readonly ILogger<ValkeyUserWebhook> _logger;

    public ValkeyUserWebhook(ILogger<ValkeyUserWebhook>? logger = null)
    {
        _logger = logger ?? NullLogger<ValkeyUserWebhook>.Instance;
    }

    public static void SetupWebhookWithManager(IManager mgr)
    {
        ArgumentNullException.ThrowIfNull(mgr);

        var webhook = new ValkeyUserWebhook(mgr.LoggerFactory.CreateLogger<ValkeyUserWebhook>());
        var builder = Ctrl.NewWebhookManagedBy<ValkeyUser>(mgr);
        builder.WithValidator(webhook);
        // +kubebuilder:scaffold:admission
        builder.Complete();
    }

    public Task<IReadOnlyList<string>?> ValidateCreateAsync(ValkeyUser obj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(obj);
        _logger.LogInformation("Validating create for ValkeyUser {Name}", obj.Metadata?.Name);

        ValidateCommon(obj);
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    public Task<IReadOnlyList<string>?> ValidateUpdateAsync(ValkeyUser oldObj, ValkeyUser newObj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(oldObj);
        ArgumentNullException.ThrowIfNull(newObj);
        _logger.LogInformation("Validating update for ValkeyUser {Name}", newObj.Metadata?.Name);

        if (ValkeyAdmissionRules.IsFinalizerUpdate(oldObj, newObj))
            return Task.FromResult<IReadOnlyList<string>?>(null);
        ValidateCommon(newObj);

        if (!string.Equals(oldObj.Spec.TargetRef.Kind, newObj.Spec.TargetRef.Kind, StringComparison.Ordinal) ||
            !string.Equals(oldObj.Spec.TargetRef.Name, newObj.Spec.TargetRef.Name, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("spec.targetRef is immutable after creation.");
        }

        if (!string.Equals(oldObj.Spec.Username, newObj.Spec.Username, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("spec.username is immutable after creation.");
        }

        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    public Task<IReadOnlyList<string>?> ValidateDeleteAsync(ValkeyUser obj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(obj);
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    private static void ValidateCommon(ValkeyUser obj)
    {
        if (string.IsNullOrWhiteSpace(obj.Spec.TargetRef.Name))
        {
            throw new InvalidOperationException("spec.targetRef.name must not be empty.");
        }

        if (string.IsNullOrWhiteSpace(obj.Spec.PasswordSecretRef.Name))
        {
            throw new InvalidOperationException("spec.passwordSecretRef.name must not be empty.");
        }

        ValkeyAdmissionRules.ValidateUserSpec(obj.Spec);
    }
}
