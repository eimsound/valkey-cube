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
*/using KubeMachinery.Schema;

// +kubebuilder:ac:generate=true
namespace ValkeyCube.Api.V1alpha1;

/// <summary>
/// Registers all Kubernetes API types in group <c>valkey.valkey-cube.io/v1alpha1</c> into a <see cref="Scheme"/>.
/// </summary>
public static partial class GroupVersionInfo
{
    public static readonly GroupVersion GroupVersion = new("valkey.valkey-cube.io", "v1alpha1");

    public static readonly SchemeBuilder SchemeBuilder = new SchemeBuilder(GroupVersion)
        .Register<ValkeyCluster>()
        .Register<ValkeySentinel>()
        .Register<ValkeyUser>()
        .Register<ValkeyBackup>()
        .Register<ValkeyScheduledBackup>()
        .Register<ValkeyRestore>()
        // +kubebuilder:scaffold:scheme-types
        ;

    public static Scheme AddToScheme(Scheme scheme) => SchemeBuilder.AddToScheme(scheme);
}