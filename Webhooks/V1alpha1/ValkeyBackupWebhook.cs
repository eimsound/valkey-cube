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
using KubeMachinery.Annotations;
using ValkeyCube.Api.V1alpha1;

namespace ValkeyCube.Webhooks.V1alpha1;

[KubebuilderWebhook(
    Path = "/validate-valkey-valkey-cube-io-v1alpha1-valkeybackup",
    Mutating = false,
    FailurePolicy = "fail",
    SideEffects = "None",
    Groups = ["valkey.valkey-cube.io"],
    Resources = ["valkeybackups"],
    Verbs = ["create", "update"],
    Versions = ["v1alpha1"],
    Name = "vvalkeybackup-v1alpha1.valkey.valkey-cube.io",
    AdmissionReviewVersions = ["v1"])]
public sealed class ValkeyBackupWebhook : S3EndpointWebhook<ValkeyBackup, ValkeyBackupSpec>
{
    public static void SetupWebhookWithManager(IManager mgr) =>
        Ctrl.NewWebhookManagedBy<ValkeyBackup>(mgr).WithValidator(new ValkeyBackupWebhook()).Complete();

    protected override void ValidateSpec(ValkeyBackupSpec spec)
    {
        ValkeyAdmissionRules.ValidateDestination(spec.Destination);
    }

    protected override string? InvalidEndpointField(ValkeyBackupSpec spec) =>
        spec.Destination.InvalidEndpointField() is { } field ? $"spec.destination.{field}" : null;
}
