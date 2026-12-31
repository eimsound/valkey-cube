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

using System.Diagnostics;
using Xunit;

namespace ValkeyCube.Tests;

public sealed class E2eTests
{
    [E2eFact]
    public async Task ValkeyCluster_ReachesReadyWithAllThreeShards()
    {
        var cluster = Environment.GetEnvironmentVariable("KIND_CLUSTER");
        var config = Environment.GetEnvironmentVariable("KUBECONFIG");
        Assert.False(string.IsNullOrEmpty(cluster));
        Assert.False(string.IsNullOrEmpty(config));

        async Task<string> Kubectl(params string[] args)
        {
            var start = new ProcessStartInfo(Environment.GetEnvironmentVariable("KUBECTL") ?? "kubectl")
            {
                ArgumentList = { "--kubeconfig", config, "--context", $"kind-{cluster}", "-n", "valkey-cube-system" },
                RedirectStandardOutput = true,
                RedirectStandardError = true
            };
            foreach (var arg in args) start.ArgumentList.Add(arg);

            using var process = Process.Start(start);
            Assert.NotNull(process);
            var output = process.StandardOutput.ReadToEndAsync();
            var error = process.StandardError.ReadToEndAsync();
            await process.WaitForExitAsync();
            Assert.True(process.ExitCode == 0, $"kubectl {args[0]} exited {process.ExitCode}\n{await error}");
            return await output;
        }

        const string resource = "valkeycluster/smoke";
        await Kubectl("wait", resource, "--for=condition=Ready", "--timeout=5m");
        Assert.Equal("Ready 3", await Kubectl("get", resource, "-o", "jsonpath={.status.phase} {.status.readyShards}"));
    }

    private sealed class E2eFactAttribute : FactAttribute
    {
        public E2eFactAttribute()
        {
            if (!string.Equals(Environment.GetEnvironmentVariable("CUBEBUILDER_E2E"), "true", StringComparison.OrdinalIgnoreCase))
            {
                Skip = "Run make test-e2e to provision the isolated Kind cluster.";
            }
        }
    }
}
