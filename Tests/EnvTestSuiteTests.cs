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
*/using ControllerRuntime.EnvTest;
using Xunit;

namespace ValkeyCube.Tests;

public sealed class EnvTestSuiteTests
{
    [EnvTestFact]
    public async Task EnvTestEnvironment_StartsLocalControlPlane()
    {
        var assetsDir = Environment.GetEnvironmentVariable("KUBEBUILDER_ASSETS");
        if (string.IsNullOrWhiteSpace(assetsDir))
        {
            return;
        }

        await using var env = new EnvTestEnvironment(new EnvTestOptions
        {
            BinaryAssetsDirectory = assetsDir,
            ErrorIfCrdPathMissing = false
        });

        var config = await env.StartAsync();
        Assert.NotNull(config);
        Assert.True(env.IsRunning);
    }

    private sealed class EnvTestFactAttribute : FactAttribute
    {
        public EnvTestFactAttribute()
        {
            if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("KUBEBUILDER_ASSETS")))
            {
                Skip = "Set KUBEBUILDER_ASSETS to run EnvTest integration tests.";
            }
        }
    }
}