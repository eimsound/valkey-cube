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

using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Webhooks.V1alpha1;
using Xunit;

namespace ValkeyCube.Tests.Webhooks.V1alpha1;

public sealed class ValkeyClusterWebhookTests
{
    private static ValkeyCluster CreateValidCluster(string name = "prod-cache") => new()
    {
        Metadata = new V1ObjectMeta { Name = name, NamespaceProperty = "default" },
        Spec = new ValkeyClusterSpec
        {
            Shards = 3,
            ReplicasPerShard = 1,
            Tls = new ValkeyTlsSpec { Enabled = true, SecretName = "prod-cache-tls" },
            Placement = new ValkeyPlacementSpec
            {
                PreferredZones = ["az-a", "az-b", "az-c"],
                StrictZoneQuorum = true
            }
        }
    };

    [Theory]
    [InlineData(3, 1, -1, false)]
    [InlineData(1000, 1, 0, true)]
    [InlineData(1000, 2, 0, false)]
    [InlineData(3, 1, 680, true)]
    [InlineData(3, 1, 681, false)]
    [InlineData(4, 5, 506, true)]
    [InlineData(4, 5, 507, false)]
    [InlineData(512, 3, 0, true)]
    [InlineData(512, 3, 1, false)]
    [InlineData(3, 1, int.MaxValue, false)]
    [InlineData(int.MaxValue, int.MaxValue, int.MaxValue, false)]
    [InlineData(0, 1, 0, false)]
    public async Task CreateAndUpdateEnforceMemberBudget(int shards, int replicas, int readers, bool valid)
    {
        var webhook = new ValkeyClusterWebhook();
        var obj = CreateValidCluster();
        obj.Spec.Placement.StrictZoneQuorum = false;
        obj.Spec.Shards = shards;
        obj.Spec.ReplicasPerShard = replicas;
        obj.Spec.ReadersPerShard = readers;
        if (valid)
        {
            Assert.Null(await webhook.ValidateCreateAsync(obj));
            Assert.Null(await webhook.ValidateUpdateAsync(CreateValidCluster(), obj));
        }
        else
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(obj));
            Assert.Contains(shards == 0 ? "spec.shards" : readers < 0 ? "spec.readersPerShard" : "2048", error.Message);
            await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateUpdateAsync(CreateValidCluster(), obj));
        }
    }

    [Theory]
    [InlineData("0")]
    [InlineData("-1Mi")]
    [InlineData("10bananas")]
    public async Task RejectsInvalidStorageAndContainerQuantities(string value)
    {
        var webhook = new ValkeyClusterWebhook();
        var root = CreateValidCluster();
        root.Spec!.Storage.Size = value;
        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(root));
        root.Spec.Storage.Size = "10Gi";
        root.Spec.Pod.Resources = new() { Limits = new() { ["memory"] = value } };
        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(root));
    }

    [Fact]
    public async Task RejectsAutoscalingCapacityOverflow()
    {
        var root = CreateValidCluster();
        root.Spec!.ReadersPerShard = 1;
        root.Spec.ShardAutoscaling = new() { Enabled = true, MinShards = 3, MaxShards = 683 };
        await Assert.ThrowsAsync<InvalidOperationException>(() => new ValkeyClusterWebhook().ValidateCreateAsync(root));
    }

    [Fact]
    public async Task ValidateCreateAsync_ValidCluster_Succeeds()
    {
        var webhook = new ValkeyClusterWebhook();
        var warnings = await webhook.ValidateCreateAsync(CreateValidCluster());
        Assert.Null(warnings);
    }

    [Theory]
    [InlineData("redis:7.2")]
    [InlineData("redis:9.2.2")]
    [InlineData("redis/redis-stack:latest")]
    [InlineData("redis/redis-stack-server:latest")]
    [InlineData("localhost:5000/cache/REDIS-SERVER:9.2.2")]
    [InlineData("localhost:5000/valkey/valkey:9.1.0")]
    [InlineData("valkey/val key:9.2.2")]
    [InlineData("valkey/valkey:9.2.2\t")]
    [InlineData("valkey/valkey:8.1.0")]
    [InlineData("valkey/valkey:9.0.0")]
    [InlineData("valkey/valkey:9.1.4")]
    public async Task ValidateCreateAsync_UnsupportedImage_Rejects(string image)
    {
        var webhook = new ValkeyClusterWebhook();
        var obj = CreateValidCluster();
        obj.Spec.Pod.Image = image;

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(obj));
    }

    [Theory]
    [InlineData("localhost:5000/valkey/valkey:9.2.2")]
    [InlineData("valkey/valkey:9.2.2@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")]
    public async Task ValidateCreateAsync_SupportedImage_Succeeds(string image)
    {
        var obj = CreateValidCluster();
        obj.Spec.Pod.Image = image;
        Assert.Null(await new ValkeyClusterWebhook().ValidateCreateAsync(obj));
    }

    [Fact]
    public async Task ValidateCreateAsync_NullSections_UseDefaultsIncludingEnabledTls()
    {
        var webhook = new ValkeyClusterWebhook();
        var obj = CreateValidCluster();
        obj.Spec.Pod = null!;
        obj.Spec.Placement = null!;
        obj.Spec.Persistence = null!;
        obj.Spec.Storage = null!;
        Assert.Null(await webhook.ValidateCreateAsync(obj));

        obj.Spec.Tls = null!;
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(obj));
        Assert.Contains("spec.tls", error.Message);
    }

    [Theory]
    [InlineData("az-a")]
    [InlineData("az-a", "az-b")]
    [InlineData("az-a", "az-b", "az-a")]
    [InlineData("az-a", "az-b", " ")]
    public async Task ValidateCreateAsync_InvalidStrictZones_Rejects(params string[] zones)
    {
        var obj = CreateValidCluster();
        obj.Spec.Placement.PreferredZones = [.. zones];
        await Assert.ThrowsAsync<InvalidOperationException>(() => new ValkeyClusterWebhook().ValidateCreateAsync(obj));
    }

    [Fact]
    public async Task ValidateCreateAsync_FourShardsAcrossThreeZonesStrictQuorum_Rejects()
    {
        var webhook = new ValkeyClusterWebhook();
        var obj = CreateValidCluster();
        obj.Spec.Shards = 4; // 2/1/1 leaves 2 primaries on zone loss, below majority 3

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(obj));
    }

    [Fact]
    public async Task ValidateCreateAsync_FiveShardsAcrossThreeZonesStrictQuorum_Succeeds()
    {
        var webhook = new ValkeyClusterWebhook();
        var obj = CreateValidCluster();
        obj.Spec.Shards = 5; // 2/2/1 leaves 3 primaries on zone loss >= majority 3

        var warnings = await webhook.ValidateCreateAsync(obj);
        Assert.Null(warnings);
    }

    [Theory]
    [InlineData("replicaof", "10.0.0.1 6379")]
    [InlineData("save", "60 10")]
    [InlineData("aclfile", "/tmp/x.acl")]
    [InlineData("tls-port", "6379")]
    [InlineData("unknown-directive", "123")]
    public async Task ValidateCreateAsync_ForbiddenOrUnknownConfig_Rejects(string key, string value)
    {
        var webhook = new ValkeyClusterWebhook();
        var obj = CreateValidCluster();
        obj.Spec.Config = new Dictionary<string, string> { [key] = value };

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(obj));
    }

    [Fact]
    public async Task ValidateCreateAsync_AllowListedConfig_Succeeds()
    {
        var webhook = new ValkeyClusterWebhook();
        var obj = CreateValidCluster();
        obj.Spec.Config = new Dictionary<string, string>
        {
            ["maxmemory"] = "2gb",
            ["maxmemory-policy"] = "allkeys-lru"
        };

        var warnings = await webhook.ValidateCreateAsync(obj);
        Assert.Null(warnings);
    }

    [Fact]
    public async Task ValidateCreateAsync_OverlongClusterName_Rejects()
    {
        var webhook = new ValkeyClusterWebhook();
        var obj = CreateValidCluster(new string('a', 55));

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(obj));
    }

    [Theory]
    [InlineData("prod.cache")]
    [InlineData("1-cache")]
    [InlineData("cache-")]
    [InlineData("Cache")]
    public async Task ValidateCreateAsync_InvalidDnsLabel_Rejects(string name)
    {
        var obj = CreateValidCluster(name);
        await Assert.ThrowsAsync<InvalidOperationException>(() => new ValkeyClusterWebhook().ValidateCreateAsync(obj));
    }

    [Fact]
    public async Task ValidateUpdateAsync_ImplicitRetainToDeleteDuringOperation_Rejects()
    {
        var webhook = new ValkeyClusterWebhook();
        var oldObj = CreateValidCluster();
        oldObj.Status = new ValkeyClusterStatus
        {
            Operation = new ValkeyOperationRecord { Id = "op-1", Phase = ValkeyOperationPhases.Dispatched }
        };
        var newObj = CreateValidCluster();
        newObj.Spec.Storage.RetentionPolicy.WhenDeleted = ValkeyRetentionPolicies.Delete;

        oldObj.Spec.Storage.RetentionPolicy.WhenDeleted = null!;
        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateUpdateAsync(oldObj, newObj));
        oldObj.Spec.Storage.RetentionPolicy = null!;
        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateUpdateAsync(oldObj, newObj));
        oldObj.Spec.Storage = null!;
        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateUpdateAsync(oldObj, newObj));
    }

    [Fact]
    public async Task ValidateUpdateAsync_RetentionEscalationDuringActiveOperation_Rejects()
    {
        var webhook = new ValkeyClusterWebhook();
        var oldObj = CreateValidCluster();
        oldObj.Status = new ValkeyClusterStatus
        {
            Operation = new ValkeyOperationRecord { Id = "op-1", Phase = ValkeyOperationPhases.Dispatched }
        };

        var newObj = CreateValidCluster();
        newObj.Spec.Storage.RetentionPolicy.WhenScaled = ValkeyRetentionPolicies.Delete;

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateUpdateAsync(oldObj, newObj));
    }

    [Fact]
    public async Task ValidateUpdateAsync_BootstrapMutation_Rejects()
    {
        var webhook = new ValkeyClusterWebhook();
        var oldObj = CreateValidCluster();
        oldObj.Spec.Bootstrap = new ValkeyBootstrapSpec { RestoreName = "restore-1" };

        var newObj = CreateValidCluster();
        newObj.Spec.Bootstrap = new ValkeyBootstrapSpec { RestoreName = "restore-2" };

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateUpdateAsync(oldObj, newObj));
    }
}
