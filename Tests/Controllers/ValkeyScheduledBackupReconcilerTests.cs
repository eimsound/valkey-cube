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
*/using ControllerRuntime.Client;
using ControllerRuntime.Reconcile;
using k8s.Models;
using KubeMachinery.Schema;
using ValkeyCube.Controllers;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

using ValkeyScheduledBackup = global::ValkeyCube.Api.V1alpha1.ValkeyScheduledBackup;

public sealed class ValkeyScheduledBackupReconcilerTests
{
    [Fact]
    public async Task ReconcileAsync_ExistingResource_ReturnsEmptyResult()
    {
        var scheme = Scheme.CreateDefault();
        global::ValkeyCube.Api.V1alpha1.GroupVersionInfo.AddToScheme(scheme);

        var resource = new ValkeyScheduledBackup
        {
            Metadata = new V1ObjectMeta
            {
                Name = "test-resource",
                NamespaceProperty = "default"
            }
        };

        var client = new FakeClientBuilder()
            .WithScheme(scheme)
            .WithStatusSubresource<ValkeyScheduledBackup>()
            .WithObjects(resource)
            .Build();

        var reconciler = new ValkeyScheduledBackupReconciler(client, scheme);
        var result = await reconciler.ReconcileAsync(new ReconcileRequest("default", "test-resource"));

        Assert.Equal(ReconcileResult.Empty, result);
    }

    [Fact]
    public async Task ReconcileAsync_MissingResource_IgnoresNotFound()
    {
        var scheme = Scheme.CreateDefault();
        global::ValkeyCube.Api.V1alpha1.GroupVersionInfo.AddToScheme(scheme);

        var client = new FakeClientBuilder()
            .WithScheme(scheme)
            .WithStatusSubresource<ValkeyScheduledBackup>()
            .Build();

        var reconciler = new ValkeyScheduledBackupReconciler(client, scheme);
        var result = await reconciler.ReconcileAsync(new ReconcileRequest("default", "does-not-exist"));

        Assert.Equal(ReconcileResult.Empty, result);
    }
}