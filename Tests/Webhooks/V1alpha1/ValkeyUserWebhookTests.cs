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

public sealed class ValkeyUserWebhookTests
{
    private static ValkeyUser CreateValidUser() => new()
    {
        Metadata = new V1ObjectMeta { Name = "app-reader", NamespaceProperty = "default" },
        Spec = new ValkeyUserSpec
        {
            TargetRef = new ValkeyTargetReference { Kind = ValkeyTargetKinds.ValkeyCluster, Name = "prod-cache" },
            Username = "app-reader",
            PasswordSecretRef = new SecretKeyReference { Name = "app-reader-pw", Key = "password" },
            AclRules = ["+@read", "~app:*"]
        }
    };

    [Fact]
    public async Task ValidateCreateAsync_ValidUser_Succeeds()
    {
        var webhook = new ValkeyUserWebhook();
        var warnings = await webhook.ValidateCreateAsync(CreateValidUser());
        Assert.Null(warnings);
    }

    [Theory]
    [InlineData("default")]
    [InlineData("operator")]
    [InlineData("valkey-cube-admin")]
    [InlineData("exporter")]
    [InlineData("backup")]
    public async Task ValidateCreateAsync_ReservedUsername_Rejects(string username)
    {
        var webhook = new ValkeyUserWebhook();
        var obj = CreateValidUser();
        obj.Spec.Username = username;

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(obj));
    }

    [Theory]
    [InlineData("+@all")]
    [InlineData("+@admin")]
    [InlineData("allcommands")]
    [InlineData("ALLCOMMANDS")]
    [InlineData("(+@all)")]
    [InlineData("(+@admin)")]
    [InlineData("(+config|set)")]
    [InlineData("+client")]
    [InlineData("+CLIENT")]
    [InlineData("+client|pause")]
    [InlineData("+@slow")]
    [InlineData("clearselectors")]
    [InlineData("~app(*")]
    [InlineData("~app)*")]
    [InlineData("~app\"*")]
    [InlineData("~app'*")]
    [InlineData("~app\\*")]
    [InlineData("+config|set")]
    [InlineData("+acl|setuser")]
    [InlineData("+cluster|failover")]
    [InlineData(">inline-password")]
    [InlineData("nopass")]
    [InlineData("+get +set")]
    public async Task ValidateCreateAsync_ForbiddenOrMalformedAclRule_Rejects(string rule)
    {
        var webhook = new ValkeyUserWebhook();
        var obj = CreateValidUser();
        obj.Spec.AclRules = [rule];

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(obj));
    }

    [Fact]
    public async Task ValidateUpdateAsync_TargetRefMutation_Rejects()
    {
        var webhook = new ValkeyUserWebhook();
        var oldObj = CreateValidUser();
        var newObj = CreateValidUser();
        newObj.Spec.TargetRef.Name = "other-cluster";

        await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateUpdateAsync(oldObj, newObj));
    }
}
