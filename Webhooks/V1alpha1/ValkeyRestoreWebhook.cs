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
using ValkeyCube.Storage;

namespace ValkeyCube.Webhooks.V1alpha1;

[KubebuilderWebhook(
    Path = "/validate-valkey-valkey-cube-io-v1alpha1-valkeyrestore",
    Mutating = false,
    FailurePolicy = "fail",
    SideEffects = "None",
    Groups = ["valkey.valkey-cube.io"],
    Resources = ["valkeyrestores"],
    Verbs = ["create", "update"],
    Versions = ["v1alpha1"],
    Name = "vvalkeyrestore-v1alpha1.valkey.valkey-cube.io",
    AdmissionReviewVersions = ["v1"])]
public sealed class ValkeyRestoreWebhook : S3EndpointWebhook<ValkeyRestore, ValkeyRestoreSpec>
{
    public static void SetupWebhookWithManager(IManager mgr) =>
        Ctrl.NewWebhookManagedBy<ValkeyRestore>(mgr).WithValidator(new ValkeyRestoreWebhook()).Complete();

    protected override void ValidateSpec(ValkeyRestoreSpec spec)
    {
        ValkeyAdmissionRules.ValidateSpool(spec.Spool);
    }

    protected override string? InvalidEndpointField(ValkeyRestoreSpec spec) =>
        S3Validation.TryEndpoint(spec.ExternalSource?.S3.Endpoint, out _) ? null : "spec.externalSource.s3.endpoint";
}
