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

using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Apply.Builtins.Autoscaling.V1;
using KubeMachinery.Schema;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using Xunit;

namespace ValkeyCube.Tests.Api;

public sealed class CrdContractTests
{
    private static Scheme CreateScheme()
    {
        var scheme = Scheme.CreateDefault();
        GroupVersionInfo.AddToScheme(scheme);
        return scheme;
    }

    private static string ResolveCrdPath(string fileName)
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            var candidate = Path.Combine(dir.FullName, "config", "crd", "bases", fileName);
            if (File.Exists(candidate))
            {
                return candidate;
            }

            dir = dir.Parent;
        }

        throw new FileNotFoundException($"Could not locate generated CRD '{fileName}'.");
    }

    [Fact]
    public async Task ValkeyCluster_ScaleAndPartialStatusSsa_WorkAgainstGeneratedCrdSchema()
    {
        var crdYaml = await File.ReadAllTextAsync(ResolveCrdPath("valkey.valkey-cube.io_valkeyclusters.yaml"));
        var cluster = new ValkeyCluster
        {
            Metadata = new V1ObjectMeta { Name = "prod-cache", NamespaceProperty = "default" },
            Spec = new ValkeyClusterSpec
            {
                Shards = 3,
                ReplicasPerShard = 1,
                ReadReplicas = 2,
                Tls = new ValkeyTlsSpec { Enabled = true, SecretName = "prod-tls" }
            }
        };

        var client = new FakeClientBuilder()
            .WithScheme(CreateScheme())
            .WithCrdYaml(crdYaml)
            .WithObjects(cluster)
            .Build();

        var parent = ValkeyClusterApplyConfiguration.Create("prod-cache", "default");
        var scale = ScaleApplyConfiguration.Create()
            .WithSpec(ScaleSpecApplyConfiguration.Create().WithReplicas(4));
        await client.SubResource("scale").ApplyAsync(
            parent,
            scale,
            new ApplyOptions { FieldManager = "hpa-controller" });

        var afterScale = await client.GetAsync<ValkeyCluster>(new NamespacedName("default", "prod-cache"));
        Assert.Equal(4, afterScale.Spec.ReadReplicas);
        Assert.Equal(3, afterScale.Spec.Shards);

        var partialStatus = ValkeyClusterApplyConfiguration.Create("prod-cache", "default")
            .WithStatus(ValkeyClusterStatusApplyConfiguration.Create()
                .WithPhase("Ready")
                .WithReadReplicas(4)
                .WithReaderSelector("valkey-cube.io/cluster=prod-cache,valkey-cube.io/tier=reader"));
        await client.Status().ApplyAsync(
            partialStatus,
            new ApplyOptions { FieldManager = "valkey-cluster-controller" });

        var afterStatus = await client.GetAsync<ValkeyCluster>(new NamespacedName("default", "prod-cache"));
        Assert.Equal("Ready", afterStatus.Status?.Phase);
        Assert.Equal(4, afterStatus.Status?.ReadReplicas);
        Assert.Equal("valkey-cube.io/cluster=prod-cache,valkey-cube.io/tier=reader", afterStatus.Status?.ReaderSelector);
        Assert.Equal(4, afterStatus.Spec.ReadReplicas);
    }

    [Fact]
    public async Task ValkeySentinel_ScaleSubresource_UpdatesReadReplicasIndependently()
    {
        var crdYaml = await File.ReadAllTextAsync(ResolveCrdPath("valkey.valkey-cube.io_valkeysentinels.yaml"));
        var sentinel = new ValkeySentinel
        {
            Metadata = new V1ObjectMeta { Name = "sessions", NamespaceProperty = "default" },
            Spec = new ValkeySentinelSpec
            {
                PrimaryName = "mymaster",
                DataReplicas = 2,
                SentinelReplicas = 3,
                Quorum = 2,
                ReadReplicas = 1,
                Tls = new ValkeyTlsSpec { Enabled = true, SecretName = "sessions-tls" }
            }
        };

        var client = new FakeClientBuilder()
            .WithScheme(CreateScheme())
            .WithCrdYaml(crdYaml)
            .WithObjects(sentinel)
            .Build();

        var parent = ValkeySentinelApplyConfiguration.Create("sessions", "default");
        var scale = ScaleApplyConfiguration.Create()
            .WithSpec(ScaleSpecApplyConfiguration.Create().WithReplicas(3));
        await client.SubResource("scale").ApplyAsync(
            parent,
            scale,
            new ApplyOptions { FieldManager = "hpa-controller" });

        var updated = await client.GetAsync<ValkeySentinel>(new NamespacedName("default", "sessions"));
        Assert.Equal(3, updated.Spec.ReadReplicas);
        Assert.Equal(2, updated.Spec.DataReplicas);
        Assert.Equal(3, updated.Spec.SentinelReplicas);
    }

    [Fact]
    public async Task GeneratedCrdManifests_IncludeScaleStatusCelAndMapListConditions()
    {
        var clusterYaml = await File.ReadAllTextAsync(ResolveCrdPath("valkey.valkey-cube.io_valkeyclusters.yaml"));
        Assert.Contains("specReplicasPath: .spec.readReplicas", clusterYaml, StringComparison.Ordinal);
        Assert.Contains("statusReplicasPath: .status.readReplicas", clusterYaml, StringComparison.Ordinal);
        Assert.Contains("labelSelectorPath: .status.readerSelector", clusterYaml, StringComparison.Ordinal);
        Assert.Contains("x-kubernetes-list-type: map", clusterYaml, StringComparison.Ordinal);
        Assert.Contains("x-kubernetes-validations:", clusterYaml, StringComparison.Ordinal);

        var sentinelYaml = await File.ReadAllTextAsync(ResolveCrdPath("valkey.valkey-cube.io_valkeysentinels.yaml"));
        Assert.Contains("specReplicasPath: .spec.readReplicas", sentinelYaml, StringComparison.Ordinal);
        Assert.Contains("self.sentinelReplicas % 2 == 1", sentinelYaml, StringComparison.Ordinal);

        var restoreYaml = await File.ReadAllTextAsync(ResolveCrdPath("valkey.valkey-cube.io_valkeyrestores.yaml"));
        Assert.Contains("has(self.backupName) != has(self.externalSource)", restoreYaml, StringComparison.Ordinal);
    }
}
