using System.Diagnostics;
using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Execution;

public sealed class DockerExecutionTests
{
    private sealed class DockerFactAttribute : FactAttribute
    {
        public DockerFactAttribute()
        {
            if (Environment.GetEnvironmentVariable("VALKEY_DOCKER_TEST") != "1")
                Skip = "Set VALKEY_DOCKER_TEST=1 for live execution";
        }
    }

    private static async Task<string> Docker(string? input, params string[] args)
    {
        var start = new ProcessStartInfo("docker")
        {
            RedirectStandardError = true,
            RedirectStandardOutput = true,
            RedirectStandardInput = true
        };
        foreach (var arg in args) start.ArgumentList.Add(arg);
        using var process = Process.Start(start)!;
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        if (input != null) await process.StandardInput.WriteAsync(input);
        process.StandardInput.Close();
        await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(30));
        Assert.True(process.ExitCode == 0, await stderr);
        return (await stdout).Trim();
    }

    [DockerFact]
    public async Task ClusterConfigAclDisconnectAndMissingSlots()
    {
        var f = new Fixture(new() { Tls = new() { Enabled = false } });
        var executor = new TransitionExecutor(f.State, new LiveValkeyExecutionTransport(f.Client));
        var credentials = f.Credentials with { OperatorPrimaryPassword = "rotating", OperatorSecondaryPassword = f.Credentials.OperatorPrimaryPassword };
        var user = new ApplicationUser(new() { Username = "orders", AclRules = ["+ping", "+hello"] }, "test-password");
        var ct = CancellationToken.None;
        var id = await Docker(null, "run", "-d", "valkey/valkey:9", "sleep", "150");
        try
        {
            var ip = await Docker(null, "inspect", "-f", "{{.NetworkSettings.Networks.bridge.IPAddress}}", id);
            Task WriteAcl() => Docker(ValkeyAclRenderer.RenderData(f.Credentials, false, false, [user]), "exec", "-i", id, "sh", "-c", "cat > /data/users.acl");
            await WriteAcl();
            await Docker(null, "exec", id, "sh", "-ec", """
                valkey-server --cluster-enabled yes --aclfile /data/users.acl --dir /data --daemonize yes --logfile /data/server.log
                for i in $(seq 1 60); do
                  if valkey-cli ping 2>&1 | grep -q NOAUTH; then exit 0; fi
                  sleep 0.1
                done
                cat /data/server.log
                exit 1
                """);
            var options = new ValkeyClientOptions(new(ip, 6379));
            using var admin = await ValkeyClient.ConnectAsync(options);
            var hello = await admin.Hello3Async(new(InternalUsers.Operator, f.Credentials.OperatorPrimaryPassword));
            Assert.Equal(new Version(9, 2, 2), hello.Version);
            var native = await admin.ClusterMyIdAsync();
            var run = (await admin.InfoAsync("server")).Server.RunId;
            var pod = Node(0, 0) with { PodAddress = ip, RecordedNativeId = native };
            pod = pod.With(pod.Runtime() with { NativeId = native, RunId = run });
            await admin.ClusterAddSlotsRangeAsync([new(0, 4)]);
            var observed = Cluster(1) with
            {
                Shards = [new(0, [pod], Known(pod.Name), [new(0, 4)])],
                SlotsByNativeId = new Dictionary<string, IReadOnlyList<SlotRange>> { [native] = [new(0, 4)] },
                AssignedSlotCount = 5,
                UnassignedSlotRanges = [new(5, 16383)]
            };
            async Task<ExecutionSnapshot> Snapshot() => new(await f.Client.GetAsync<ValkeyCluster>(Fixture.Key), observed);
            TransitionPlan plan = new("Bootstrap", [
                new DynamicConfigSetStep(pod.Name,native,[new("timeout","240")],false),
                new AclLoadStep(pod.Name,native),
                new ClusterAddSlotsRangeStep(pod.Name,native,[new(5,9)])], [], 1, 1, false);
            Assert.Equal(ExecutionStatus.Succeeded, await executor.ExecuteAsync(await Snapshot(), plan, credentials, [user], ct));
            Assert.Equal("240", (await admin.ConfigGetAsync("timeout"))["timeout"]);
            Assert.Equal(new SlotRange(0, 9), Assert.Single(Assert.Single(await admin.ClusterNodesAsync()).Slots));

            using var application = await ValkeyClient.ConnectAsync(options);
            await application.Hello3Async(new(user.Spec.Username, user.Password));
            Assert.Equal("PONG", await application.PingAsync());
            user.Spec.Enabled = false;
            // Emulate the kubelet Secret projection on this standalone Docker member.
            await WriteAcl();
            var result = await new PeripheralOperationCoordinator(executor).ExecuteAclUserSyncAsync(
                await Snapshot(), "revision", credentials, [user], [], ct);
            Assert.Equal(ExecutionStatus.Succeeded, result.Status);
            Assert.Equal(pod.Name, Assert.Single(result.Applied));
            Assert.False((await admin.AclGetUserAsync(user.Spec.Username))!.Enabled);
            await Assert.ThrowsAnyAsync<IOException>(() => application.PingAsync());
        }
        finally { await Docker(null, "rm", "-f", id); }
    }
}
