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

using System.Text.Json.Nodes;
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

    private static string ResolveConfigDirectory()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            var candidate = Path.Combine(dir.FullName, "config");
            if (Directory.Exists(Path.Combine(candidate, "crd", "bases")))
            {
                return candidate;
            }

            dir = dir.Parent;
        }

        throw new DirectoryNotFoundException("Could not locate config/crd/bases.");
    }

    private static string ResolveCrdPath(string fileName) =>
        Path.Combine(ResolveConfigDirectory(), "crd", "bases", fileName);

    [Theory]
    [InlineData("valkeybackups")]
    [InlineData("valkeyclusters")]
    [InlineData("valkeyrestores")]
    [InlineData("valkeyscheduledbackups")]
    [InlineData("valkeysentinels")]
    [InlineData("valkeyusers")]
    public void ConditionMapItems_RequireV1ConditionFieldsInBasesAndChart(string resource)
    {
        var path = ResolveCrdPath($"valkey.valkey-cube.io_{resource}.yaml");
        var spec = UnstructuredObject.FromYaml(File.ReadAllText(path)).Content["spec"]!;
        var chart = Path.Combine(ResolveConfigDirectory(), "..", "dist", "chart", "templates", "crd",
            $"{resource}.valkey.valkey-cube.io.yaml");
        // Both chart switches default to true. Only the wrapper and keep annotation are templated.
        var yaml = string.Join('\n', File.ReadLines(chart).Where(line => !line.StartsWith("{{-", StringComparison.Ordinal)));
        Assert.True(JsonNode.DeepEquals(spec, UnstructuredObject.FromYaml(yaml).Content["spec"]), chart);

        var versions = spec["versions"]!.AsArray();
        Assert.NotEmpty(versions);
        foreach (var version in versions)
        {
            var root = version!["schema"]!["openAPIV3Schema"]!["properties"]!;
            var conditions = root["status"]!["properties"]!["conditions"]!;
            Assert.Equal("map", conditions["x-kubernetes-list-type"]!.GetValue<string>());
            Assert.Equal("type", Assert.Single(conditions["x-kubernetes-list-map-keys"]!.AsArray())!.GetValue<string>());
            var items = conditions["items"]!;
            var required = items["required"]!.AsArray().Select(field => field!.GetValue<string>()).Order(StringComparer.Ordinal);
            Assert.Equal(new[] { "lastTransitionTime", "message", "reason", "status", "type" }, required);
            foreach (var field in required)
            {
                Assert.Equal("string", items["properties"]![field]!["type"]!.GetValue<string>());
            }
        }
    }

    [Fact]
    public void GeneratedCrds_DoNotUseForbiddenUniqueItems()
    {
        var files = Directory.GetFiles(ResolveCrdPath(""), "*.yaml");
        Assert.NotEmpty(files);
        foreach (var file in files)
        {
            Assert.DoesNotContain("uniqueItems: true", File.ReadAllText(file), StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Samples_SatisfyGeneratedRequiredFieldsAndLoadIntoFakeClient()
    {
        var files = Directory.GetFiles(Path.Combine(ResolveConfigDirectory(), "samples"), "valkey_*.yaml");
        Assert.Equal(6, files.Length);
        var kinds = new HashSet<string>(StringComparer.Ordinal);
        foreach (var file in files)
        {
            var sample = UnstructuredObject.FromYaml(await File.ReadAllTextAsync(file));
            Assert.True(kinds.Add(sample.Kind));
            var path = ResolveCrdPath($"valkey.valkey-cube.io_{sample.Kind.ToLowerInvariant()}s.yaml");
            var yaml = await File.ReadAllTextAsync(path);
            var crd = UnstructuredObject.FromYaml(yaml).Content["spec"]!;
            Assert.Equal(sample.Kind, crd["names"]!["kind"]!.GetValue<string>());
            var version = crd["versions"]![0]!;
            Assert.Equal(sample.ApiVersion, $"{crd["group"]}/{version["name"]}");

            // Check omissions before typed deserialization can supply C# initializers.
            AssertRequiredFields(sample.Content, version["schema"]!["openAPIV3Schema"]!, sample.Kind);
            var client = new FakeClientBuilder().WithScheme(CreateScheme()).WithCrdYaml(yaml).Build();
            sample.Namespace = "default";
            await client.CreateAsync(sample);
        }
    }

    private static void AssertRequiredFields(JsonNode value, JsonNode schema, string path)
    {
        if (schema["required"] is JsonArray required)
        {
            foreach (var field in required)
            {
                Assert.True(value[field!.GetValue<string>()] is not null, $"Missing {path}.{field}");
            }
        }

        if (schema["properties"] is JsonObject properties)
        {
            foreach (var (key, child) in properties)
            {
                if (value[key] is { } item)
                {
                    AssertRequiredFields(item, child!, $"{path}.{key}");
                }
            }
        }
    }

    private static JsonNode ReadSpecSchema(string resource)
    {
        var yaml = File.ReadAllText(ResolveCrdPath($"valkey.valkey-cube.io_{resource}.yaml"));
        var version = UnstructuredObject.FromYaml(yaml).Content["spec"]!["versions"]![0]!;
        return version["schema"]!["openAPIV3Schema"]!["properties"]!["spec"]!;
    }

    [Theory]
    [InlineData("valkeyclusters")]
    [InlineData("valkeysentinels")]
    public void TopologyCrds_DefaultNestedObjectsAndRequireBootstrapRestoreName(string resource)
    {
        var spec = ReadSpecSchema(resource);
        AssertRequiredFields(new JsonObject(), spec, "spec");
        var fields = spec["properties"]!;
        foreach (var key in new[] { "pod", "storage", "persistence", "tls", "metrics", "placement", "maintenance" })
        {
            Assert.Empty(fields[key]!["default"]!.AsObject());
        }

        var placement = fields["placement"]!["properties"]!;
        Assert.Empty(placement["failback"]!["default"]!.AsObject());
        Assert.Equal("set", placement["preferredZones"]!["x-kubernetes-list-type"]!.GetValue<string>());
        Assert.Empty(fields["storage"]!["properties"]!["retentionPolicy"]!["default"]!.AsObject());
        Assert.Equal("restoreName", Assert.Single(fields["bootstrap"]!["required"]!.AsArray())!.GetValue<string>());
    }

    [Theory]
    [InlineData("valkeyclusters", "readersPerShard")]
    [InlineData("valkeysentinels", "readReplicas")]
    public void OnlyOneReaderInputDefaultsToZero(string resource, string input)
    {
        var fields = ReadSpecSchema(resource)["properties"]!.AsObject();
        Assert.Equal(input, Assert.Single(fields.Select(f => f.Key), k => k.StartsWith("read", StringComparison.Ordinal)));
        Assert.Equal("0", fields[input]!["default"]!.ToString());
        Assert.Equal("0", fields[input]!["minimum"]!.ToString());
        Assert.Equal(0, new ValkeyClusterSpec().ReadersPerShard);
        Assert.Equal(0, new ValkeySentinelSpec().ReadReplicas);
    }

    [Fact]
    public void ClusterRolesDoNotGrantScale()
    {
        var config = ResolveConfigDirectory();
        foreach (var path in new[] { Path.Combine(config, "rbac"), Path.Combine(config, "..", "dist", "chart", "templates", "rbac") })
            foreach (var role in Directory.GetFiles(path, "*.yaml"))
                Assert.DoesNotContain("valkeyclusters/scale", File.ReadAllText(role), StringComparison.Ordinal);
    }

    [Fact]
    public void SentinelCrd_AllowsFullQuorumAndBoundsParallelSyncs()
    {
        var fields = ReadSpecSchema("valkeysentinels")["properties"]!;
        Assert.Equal("9", fields["quorum"]!["maximum"]!.ToString());
        var syncs = fields["parallelSyncs"]!;
        Assert.Equal("1", syncs["default"]!.ToString());
        Assert.Equal("1", syncs["minimum"]!.ToString());
        Assert.Equal("16", syncs["maximum"]!.ToString());
    }

    [Fact]
    public void ConfigDefaults_UseRawRespValuesAndPerPrimaryParallelSyncs()
    {
        Assert.False(ValkeyConfigSchema.TryGetDataRule("dynamic-hz", out _));
        Assert.False(ValkeyConfigSchema.TryGetDataRule("commandlog-execution-max-len", out _));
        Assert.Equal("128", ValkeyConfigSchema.AllowedDataDirectives["commandlog-slow-execution-max-len"].DefaultValue92);
        Assert.Equal("10000", ValkeyConfigSchema.AllowedDataDirectives["commandlog-execution-slower-than"].DefaultValue92);
        Assert.Empty(ValkeyConfigSchema.AllowedDataDirectives["notify-keyspace-events"].DefaultValue92);
        Assert.False(ValkeyConfigSchema.TryGetSentinelRule("sentinel parallel-syncs", out _));
        Assert.Equal(1, new ValkeySentinelSpec().ParallelSyncs);
        Assert.Equal(16, ValkeySentinelSpecApplyConfiguration.Create().WithParallelSyncs(16).ParallelSyncs);
    }

    [Fact]
    public async Task ValkeyCluster_ReaderSpecAndPartialStatusSsa_WorkAgainstGeneratedCrdSchema()
    {
        var crdYaml = await File.ReadAllTextAsync(ResolveCrdPath("valkey.valkey-cube.io_valkeyclusters.yaml"));
        var cluster = new ValkeyCluster
        {
            Metadata = new V1ObjectMeta { Name = "prod-cache", NamespaceProperty = "default" },
            Spec = new ValkeyClusterSpec
            {
                Shards = 3,
                ReplicasPerShard = 1,
                ReadersPerShard = 2,
                Tls = new ValkeyTlsSpec { Enabled = true, SecretName = "prod-tls" }
            }
        };

        var client = new FakeClientBuilder()
            .WithScheme(CreateScheme())
            .WithCrdYaml(crdYaml)
            .WithObjects(cluster)
            .Build();

        var parent = ValkeyClusterApplyConfiguration.Create("prod-cache", "default");
        await client.ApplyAsync(parent.WithSpec(ValkeyClusterSpecApplyConfiguration.Create().WithReadersPerShard(4)),
            new ApplyOptions { FieldManager = "argocd-controller", Force = true });

        var afterScale = await client.GetAsync<ValkeyCluster>(new NamespacedName("default", "prod-cache"));
        Assert.Equal(4, afterScale.Spec.ReadersPerShard);
        Assert.Equal(3, afterScale.Spec.Shards);

        var partialStatus = ValkeyClusterApplyConfiguration.Create("prod-cache", "default")
            .WithStatus(ValkeyClusterStatusApplyConfiguration.Create()
                .WithPhase("Ready")
                .WithDesiredReaders(12)
                .WithCurrentReaders(4));
        await client.Status().ApplyAsync(
            partialStatus,
            new ApplyOptions { FieldManager = "valkey-cluster-controller" });

        var afterStatus = await client.GetAsync<ValkeyCluster>(new NamespacedName("default", "prod-cache"));
        Assert.Equal("Ready", afterStatus.Status?.Phase);
        Assert.Equal(4, afterStatus.Status?.CurrentReaders);
        Assert.Equal(12, afterStatus.Status?.DesiredReaders);
        Assert.Equal(4, afterStatus.Spec.ReadersPerShard);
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
        Assert.DoesNotContain("scale:", clusterYaml, StringComparison.Ordinal);
        Assert.DoesNotContain("readReplicas", clusterYaml, StringComparison.Ordinal);
        Assert.DoesNotContain("readerSelector", clusterYaml, StringComparison.Ordinal);
        Assert.Contains("self.readersPerShard <= 2048 / self.shards - 1 - self.replicasPerShard", clusterYaml, StringComparison.Ordinal);
        Assert.Contains("x-kubernetes-list-type: map", clusterYaml, StringComparison.Ordinal);
        Assert.Contains("x-kubernetes-validations:", clusterYaml, StringComparison.Ordinal);

        var sentinelYaml = await File.ReadAllTextAsync(ResolveCrdPath("valkey.valkey-cube.io_valkeysentinels.yaml"));
        Assert.Contains("specReplicasPath: .spec.readReplicas", sentinelYaml, StringComparison.Ordinal);
        Assert.Contains("statusReplicasPath: .status.readReplicas", sentinelYaml, StringComparison.Ordinal);
        Assert.Contains("labelSelectorPath: .status.readerSelector", sentinelYaml, StringComparison.Ordinal);
        Assert.Contains("self.sentinelReplicas % 2 == 1", sentinelYaml, StringComparison.Ordinal);

        var restoreYaml = await File.ReadAllTextAsync(ResolveCrdPath("valkey.valkey-cube.io_valkeyrestores.yaml"));
        Assert.Contains("has(self.backupName) != has(self.externalSource)", restoreYaml, StringComparison.Ordinal);
    }
}
