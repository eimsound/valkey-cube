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
*/using k8s.Models;
using ValkeyCube.Webhooks.V1alpha1;
using Xunit;

namespace ValkeyCube.Tests.Webhooks.V1alpha1;

using ValkeySentinel = global::ValkeyCube.Api.V1alpha1.ValkeySentinel;

public sealed partial class ValkeySentinelWebhookTests
{

    [Fact]
    public async Task ValidateCreateAsync_ValidObject_AllowsCreation()
    {
        var webhook = new ValkeySentinelWebhook();
        var obj = new ValkeySentinel
        {
            Metadata = new V1ObjectMeta { Name = "sample", NamespaceProperty = "default" }
        };

        var warnings = await webhook.ValidateCreateAsync(obj);

        Assert.Null(warnings);
    }

    [Fact]
    public async Task ValidateUpdateAsync_ValidObject_AllowsUpdate()
    {
        var webhook = new ValkeySentinelWebhook();
        var oldObj = new ValkeySentinel
        {
            Metadata = new V1ObjectMeta { Name = "sample", NamespaceProperty = "default" }
        };
        var newObj = new ValkeySentinel
        {
            Metadata = new V1ObjectMeta { Name = "sample", NamespaceProperty = "default" }
        };

        var warnings = await webhook.ValidateUpdateAsync(oldObj, newObj);

        Assert.Null(warnings);
    }

    [Fact]
    public async Task ValidateDeleteAsync_ValidObject_AllowsDeletion()
    {
        var webhook = new ValkeySentinelWebhook();
        var obj = new ValkeySentinel
        {
            Metadata = new V1ObjectMeta { Name = "sample", NamespaceProperty = "default" }
        };

        var warnings = await webhook.ValidateDeleteAsync(obj);

        Assert.Null(warnings);
    }
}