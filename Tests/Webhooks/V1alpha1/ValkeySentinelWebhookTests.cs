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

public sealed class ValkeySentinelWebhookTests
{
    private static ValkeySentinel CreateValidSentinel(string name = "sessions") => new()
    {
        Metadata = new V1ObjectMeta { Name = name, NamespaceProperty = "default" },
        Spec = new ValkeySentinelSpec
        {
            PrimaryName = "mymaster",
            DataReplicas = 2,
            SentinelReplicas = 3,
            Quorum = 2,
            Tls = new ValkeyTlsSpec { Enabled = true, SecretName = "sessions-tls" }
        }
    };

    [Fact]
    public async Task ValidateCreateAsync_ValidSentinel_Succeeds()
    {
        var webhook = new ValkeySentinelWebhook();
        var warnings = await webhook.ValidateCreateAsync(CreateValidSentinel());
        Assert.Null(warnings);
    }

    [Fact]
    public async Task ValidateCreateAsync_EvenSentinelReplicas_Rejects()
    {
        var webhook = new ValkeySentinelWebhook();
        var obj = CreateValidSentinel();
        obj.Spec.SentinelReplicas = 4;
        obj.Spec.Quorum = 3;

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(obj));
    }

    [Fact]
    public async Task ValidateCreateAsync_NonMajorityQuorum_Rejects()
    {
        var webhook = new ValkeySentinelWebhook();
        var obj = CreateValidSentinel();
        obj.Spec.SentinelReplicas = 5;
        obj.Spec.Quorum = 2;

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(obj));
    }

    [Fact]
    public async Task ValidateCreateAsync_SentinelMonitorInSentinelConfig_Rejects()
    {
        var webhook = new ValkeySentinelWebhook();
        var obj = CreateValidSentinel();
        obj.Spec.SentinelConfig = new Dictionary<string, string> { ["sentinel monitor"] = "mymaster 127.0.0.1 6379 2" };

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(obj));
    }

    [Fact]
    public async Task ValidateUpdateAsync_PrimaryNameChange_Rejects()
    {
        var webhook = new ValkeySentinelWebhook();
        var oldObj = CreateValidSentinel();
        var newObj = CreateValidSentinel();
        newObj.Spec.PrimaryName = "other-master";

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateUpdateAsync(oldObj, newObj));
    }
}
