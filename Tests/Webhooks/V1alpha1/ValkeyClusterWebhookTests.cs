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

    [Fact]
    public async Task ValidateCreateAsync_ValidCluster_Succeeds()
    {
        var webhook = new ValkeyClusterWebhook();
        var warnings = await webhook.ValidateCreateAsync(CreateValidCluster());
        Assert.Null(warnings);
    }

    [Theory]
    [InlineData("redis:7.2")]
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
