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
*/using System.Text.Json.Serialization;
using k8s.Models;
using KubeMachinery.Annotations;
using KubeMachinery.Schema;

namespace ValkeyCube.Api.V1alpha1;

/// <summary>
/// Defines the desired state of <see cref="ValkeyRestore"/>.
/// </summary>
public sealed partial class ValkeyRestoreSpec
{
    /// <summary>
    /// Foo is an example field of ValkeyRestore. Edit ValkeyRestore.cs to remove/update.
    /// </summary>
    [JsonPropertyName("foo")]
    public string? Foo { get; set; }
}

/// <summary>
/// Defines the observed state of <see cref="ValkeyRestore"/>.
/// </summary>
public sealed partial class ValkeyRestoreStatus
{
    /// <summary>
    /// Represents the observations of a ValkeyRestore's current state.
    /// </summary>
    [JsonPropertyName("conditions")]
    public List<V1Condition> Conditions { get; set; } = [];
}

/// <summary>
/// ValkeyRestore is the Schema for the valkeyrestores API.
/// </summary>
// +genclient
// +kubebuilder:ac:generate=true
[KubebuilderObject(Root = true)]
[KubebuilderResource(
    Group = "valkey.valkey-cube.io",
    Version = "v1alpha1",
    Kind = "ValkeyRestore",
    Plural = "valkeyrestores",
    Scope = ResourceScope.Namespaced)]
[KubebuilderSubresourceStatus]
public partial class ValkeyRestore : CustomResource<ValkeyRestoreSpec, ValkeyRestoreStatus>
{
    public ValkeyRestore()
    {
        ApiVersion = GroupVersionInfo.GroupVersion.ApiVersion;
        Kind = "ValkeyRestore";
    }
}