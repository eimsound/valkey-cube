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
*/using System.Diagnostics;
using Xunit;

namespace ValkeyCube.Tests;

public sealed class E2eTests
{
    [E2eFact]
    public async Task KindCluster_IsReachableForEndToEndTesting()
    {
        if (!string.Equals(Environment.GetEnvironmentVariable("CUBEBUILDER_E2E"), "true", StringComparison.OrdinalIgnoreCase))
        {
            return;
        }

        var kubectl = Environment.GetEnvironmentVariable("KUBECTL") ?? "kubectl";
        var kindCluster = Environment.GetEnvironmentVariable("KIND_CLUSTER") ?? "valkey-cube-test-e2e";
        var psi = new ProcessStartInfo(kubectl)
        {
            ArgumentList = { "--context", $"kind-{kindCluster}", "cluster-info" },
            UseShellExecute = false
        };

        using var process = Process.Start(psi);
        Assert.NotNull(process);
        await process!.WaitForExitAsync();
        Assert.Equal(0, process.ExitCode);
    }

    private sealed class E2eFactAttribute : FactAttribute
    {
        public E2eFactAttribute()
        {
            if (!string.Equals(Environment.GetEnvironmentVariable("CUBEBUILDER_E2E"), "true", StringComparison.OrdinalIgnoreCase))
            {
                Skip = "Set CUBEBUILDER_E2E=true to run Kind E2E tests.";
            }
        }
    }
}