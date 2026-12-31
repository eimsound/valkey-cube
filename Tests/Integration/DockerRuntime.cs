using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using ControllerRuntime.Client;
using ControllerRuntime.Reconcile;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Tests.Controllers;
using ValkeyCube.Tool;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Controllers.PeripheralFixture;

namespace ValkeyCube.Tests.Integration;

[CollectionDefinition("Integration", DisableParallelization = true)]
public sealed class IntegrationCollection;

internal sealed class DockerFactAttribute : FactAttribute
{
    public DockerFactAttribute()
    {
        if (Environment.GetEnvironmentVariable("VALKEY_DOCKER_TEST") != "1")
            Skip = "Set VALKEY_DOCKER_TEST=1 for the live Valkey lifecycle";
    }
}

// The fake API stores the real reconciler output. Only scheduling, volume projection,
// Pod readiness, EndpointSlices and the Job controller are simulated here.
internal sealed class DockerRuntime : IAsyncDisposable
{
    private const string Image = "valkey/valkey:9";
    private readonly string root = Directory.CreateTempSubdirectory().FullName;
    private readonly Dictionary<string, string> containers = [];
    private string? recoveryNetwork;

    internal async Task StopAllAndChangeNetwork()
    {
        await Stop();
        foreach (var pod in await Pods()) await Client.DeleteAsync(pod);
        var network = "recovery-" + Guid.NewGuid().ToString("N");
        await Run("docker", "network", "create", "--internal", network);
        recoveryNetwork = network;
    }
    private readonly TopologyFixture fixture;
    internal InMemoryFakeClient Client => fixture.Client;
    internal readonly OperationStateMachine State;
    internal readonly LiveValkeyNodeProbe Probe = new();
    internal readonly IReconciler Topology, User, Backup, Schedule, Restore;
    internal readonly FakeTimeProvider ScheduleClock = new();
    internal string Target = "db";
    internal int Restored { get; private set; }
    internal IEnumerable<string> Events => fixture.Events.Events.Select(e => e.Reason);

    internal DockerRuntime(bool cluster, TimeProvider? userClock = null)
    {
        fixture = new(cluster, spec: new() { Tls = new() { Enabled = false }, Placement = new() { StrictZoneQuorum = false } });
        var scheme = ((IKubeClient)Client).Scheme;
        State = new OperationStateMachine(Client);
        var executor = new TransitionExecutor(State, new LiveValkeyExecutionTransport(Client));
        var operations = new PeripheralOperationCoordinator(executor);
        var artifacts = new LiveBackupArtifactStore(Client);
        Topology = cluster
            ? new ValkeyClusterReconciler(Client, scheme, null, Client, State, executor, Probe, eventRecorder: fixture.Events)
            : new ValkeySentinelReconciler(Client, scheme, null, Client, State, executor, Probe, eventRecorder: fixture.Events);
        User = new ValkeyUserReconciler(Client, scheme, null, Client, operations, Probe, clock: userClock);
        Backup = new ValkeyBackupReconciler(Client, scheme, null, Client, operations, Probe, null, artifacts);
        Schedule = new ValkeyScheduledBackupReconciler(Client, scheme, null, Client, clock: ScheduleClock);
        Restore = new ValkeyRestoreReconciler(Client, scheme, null, Client, operations, Probe, artifacts);
    }

    internal Task<T> Read<T>(string name) where T : class, k8s.IKubernetesObject<V1ObjectMeta> =>
        Client.GetAsync<T>(new("ns", name));
    internal Task<ValkeyCluster> Cluster() => Read<ValkeyCluster>(Target);
    internal Task<ValkeySentinel> Sentinel() => Read<ValkeySentinel>(Target);
    internal async Task<InternalCredentialBundle> Credentials() =>
        InternalCredentialBundle.FromSecret(await Read<V1Secret>(new WorkloadNaming(
            Topology is ValkeyClusterReconciler ? "ValkeyCluster" : "ValkeySentinel", Target).Acl));

    internal static async Task<ValkeyClient> Connect(V1Pod pod, string password, string user = InternalUsers.Operator,
        ValkeyTlsOptions? tls = null)
    {
        var client = await ValkeyClient.ConnectAsync(new(new(pod.Status.PodIP, 6379)) { Tls = tls });
        try
        {
            Assert.Equal(new Version(9, 2, 2), (await client.Hello3Async(new(user, password))).Version);
            return client;
        }
        catch { client.Dispose(); throw; }
    }

    internal static async Task<string?> Get(ValkeyClient client, string key) =>
        await client.ExecuteAsync(["GET", key]) is Resp3Value.BulkString value ? Encoding.UTF8.GetString(value.Payload.Span) : null;

    internal async Task Until(Func<Task<bool>> done, IReconciler? controller = null, string? name = null,
        int seconds = 50, int pollMilliseconds = 250)
    {
        var timer = Stopwatch.StartNew();
        do
        {
            await (controller ?? Topology).ReconcileAsync(new("ns", name ?? Target));
            await Sync();
            if (await done()) return;
            await Task.Delay(pollMilliseconds);
        } while (timer.Elapsed.TotalSeconds < seconds);
        var conditions = Topology is ValkeyClusterReconciler ? (await Cluster()).Status?.Conditions : (await Sentinel()).Status?.Conditions;
        Assert.Fail($"{name ?? Target} timed out. " + string.Join(", ", (conditions ?? []).Select(c => c.Reason + " " + c.Message))
            + " " + string.Join(", ", Events.TakeLast(5)));
    }

    internal async Task<V1Pod[]> Pods() => (await Client.ListAsync<V1Pod>()).Where(p =>
        p.Metadata.Labels[WorkloadLabels.Target] == Target && p.Metadata.Labels.ContainsKey(WorkloadLabels.Tier)).ToArray();

    internal async Task Sync(string? deferProjectionFor = null)
    {
        foreach (var pvc in await Client.ListAsync<V1PersistentVolumeClaim>())
        {
            if (pvc.Status?.Phase == "Bound") continue;
            pvc.Status = new() { Phase = "Bound" };
            await Client.Status().UpdateAsync(pvc);
        }
        var pods = await Pods();
        await Remove(containers.Keys.Except(pods.Select(p => p.Metadata.Name)).ToArray());
        foreach (var pod in pods)
        {
            string name = pod.Metadata.Name;
            if (name == deferProjectionFor && containers.ContainsKey(name)) continue;
            var paths = await Project(name, pod.Spec);
            if (containers.ContainsKey(name)) continue;
            foreach (var init in pod.Spec.InitContainers ?? [])
            {
                Assert.Equal("restore", init.Name);
                Assert.Empty(Directory.EnumerateFileSystemEntries(paths["data"]));
                await Tool(init, paths);
                Assert.True(File.Exists(Path.Join(paths["data"], ValkeyToolContract.RestoreMarkerFileName)));
                Restored++;
            }
            var container = Assert.Single(pod.Spec.Containers);
            var id = Track(name);
            List<string> args = ["run", "-d", "--name", id, "--user", await Identity()];
            if (recoveryNetwork != null) args.AddRange(["--network", recoveryNetwork]);
            foreach (var mount in container.VolumeMounts)
                args.AddRange(["-v", paths[mount.Name] + ":" + mount.MountPath + (mount.ReadOnlyProperty == true ? ":ro" : "")]);
            foreach (var env in container.Env ?? []) args.AddRange(["-e", env.Name + "=" + env.Value]);
            await Run("docker", [.. args, Image, .. container.Command, .. container.Args]);
            var ip = await Run("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", id);
            for (int i = 0; ; i++)
            {
                if (ip.Length == 0 || i == 60) Assert.Fail(await Run("docker", "logs", id));
                using var tcp = new TcpClient();
                try { await tcp.ConnectAsync(ip, container.Ports[0].ContainerPort); break; }
                catch (SocketException) { await Task.Delay(100); }
            }
            Assert.Equal(container.Args[1], File.ReadAllText(Path.Join(paths["data"], ".valkey-cube-incarnation")).Trim());
            pod.Spec.NodeName = "node" + (containers.Count % 3);
            await Client.UpdateAsync(pod);
            pod.Status = new()
            {
                InitContainerStatuses = pod.Spec.InitContainers?.Select(init => new V1ContainerStatus
                { Name = init.Name, State = new() { Terminated = new() { ExitCode = 0 } } }).ToList(),
                Phase = "Running",
                PodIP = ip,
                Conditions = [new() { Type = "Ready", Status = "True" }]
            };
            await Client.Status().UpdateAsync(pod);
        }
        var names = new WorkloadNaming(Topology is ValkeyClusterReconciler ? "ValkeyCluster" : "ValkeySentinel", Target);
        await ReadEndpointSlices.Sync(Client, names.Client);
        await ReadEndpointSlices.Sync(Client, names.Read);
    }

    private async Task<Dictionary<string, string>> Project(string pod, V1PodSpec spec)
    {
        Dictionary<string, string> paths = [];
        foreach (var volume in spec.Volumes)
        {
            string dir = paths[volume.Name] = Directory.CreateDirectory(Path.Join(root,
                volume.PersistentVolumeClaim?.ClaimName ?? pod + "-" + volume.Name)).FullName;
            void Write(string path, byte[] contents)
            {
                var file = Path.Join(dir, path);
                if (File.Exists(file) && File.ReadAllBytes(file).SequenceEqual(contents)) return;
                File.WriteAllBytes(file + ".new", contents);
                File.Move(file + ".new", file, true);
            }
            async Task Secret(string name, IList<V1KeyToPath>? items, bool optional = false)
            {
                var data = (await Read<V1Secret>(name)).Data;
                if (items == null) foreach (var pair in data) Write(pair.Key, pair.Value);
                else foreach (var item in items)
                    if (!optional || data.ContainsKey(item.Key)) Write(item.Path, data[item.Key]);
            }
            if (volume.Secret is { } secret) await Secret(secret.SecretName, secret.Items);
            foreach (var source in volume.Projected?.Sources ?? [])
            {
                if (source.ConfigMap is { } map)
                {
                    var data = (await Read<V1ConfigMap>(map.Name)).Data;
                    foreach (var item in map.Items) Write(item.Path, Encoding.UTF8.GetBytes(data[item.Key]));
                }
                if (source.Secret is { } projection) await Secret(projection.Name, projection.Items, projection.Optional == true);
            }
        }
        return paths;
    }

    // Preserve the generated argv, translating only mount points and the kubelet termination file.
    private async Task<string?> Tool(V1Container tool, Dictionary<string, string> paths)
    {
        Assert.Equal("/valkey-tool", Assert.Single(tool.Command));
        string result = Path.Join(root, "termination");
        string Translate(string arg)
        {
            if (arg == tool.TerminationMessagePath) return result;
            foreach (var mount in tool.VolumeMounts)
                if (arg == mount.MountPath || arg.StartsWith(mount.MountPath + "/", StringComparison.Ordinal))
                    return paths[mount.Name] + arg[mount.MountPath.Length..];
            return arg;
        }
        using var error = new StringWriter();
        int code = await ValkeyToolCli.RunAsync(tool.Args.Select(Translate).ToArray(), TextWriter.Null, error);
        Assert.True(code == 0, $"{tool.Name} exited {code} {error}");
        return tool.TerminationMessagePath == null ? null : File.ReadAllText(result);
    }

    internal async Task ExecuteJob(V1Job job)
    {
        var spec = job.Spec.Template.Spec;
        var pod = new V1Pod { Metadata = Meta("capture"), Spec = spec };
        pod.Metadata.Labels = job.Metadata.Labels;
        await Client.CreateAsync(pod);
        var paths = await Project("capture", spec);
        var replicas = (await Pods()).Where(p => p.Metadata.Labels[WorkloadLabels.Role] == "replica")
            .Select(p => p.Status.PodIP + ":6379").ToHashSet();
        Assert.Equal(4, spec.InitContainers.Count);
        foreach (var capture in spec.InitContainers.Take(3))
        {
            Assert.StartsWith("capture-", capture.Name);
            Assert.True(replicas.Remove(capture.Args[capture.Args.IndexOf(ValkeyToolContract.EndpointFlag) + 1]));
            await Tool(capture, paths);
        }
        Assert.Empty(replicas);
        var verify = spec.InitContainers.Last();
        Assert.Equal("verify-rdb", verify.Name);
        var id = Track("verify");
        try
        {
            await Run("docker", ["run", "--name", id, "--user", await Identity(), "-v", paths["spool"] + ":/spool:ro",
                Image, .. verify.Command, .. verify.Args]);
        }
        finally { await Remove("verify"); }
        var upload = Assert.Single(spec.Containers);
        Assert.Equal("upload", upload.Name);
        var summary = await Tool(upload, paths);
        pod.Status = new()
        {
            InitContainerStatuses = spec.InitContainers.Select(c => new V1ContainerStatus
            { Name = c.Name, State = new() { Terminated = new() { ExitCode = 0 } } }).ToList(),
            ContainerStatuses = [new() { Name = upload.Name, State = new() { Terminated = new() { ExitCode = 0, Message = summary } } }]
        };
        await Client.Status().UpdateAsync(pod);
        job.Status = new() { Succeeded = 1 };
        await Client.Status().UpdateAsync(job);
    }

    private static async Task<string> Identity() => await Run("id", "-u") + ":" + await Run("id", "-g");
    private string Track(string key) => containers[key] = "cube-" + Guid.NewGuid().ToString("N");

    internal static async Task<string> Run(string file, params string[] args)
    {
        var start = new ProcessStartInfo(file) { RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (var arg in args) start.ArgumentList.Add(arg);
        using var process = Process.Start(start)!;
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        try { await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(30)); }
        catch (TimeoutException) { process.Kill(true); throw; }
        Assert.True(process.ExitCode == 0, await stderr + await stdout);
        return (await stdout).Trim();
    }

    private async Task Remove(params string[] keys)
    {
        if (keys.Length == 0) return;
        await Run("docker", ["rm", "-fv", .. keys.Select(k => containers[k])]);
        foreach (var key in keys) containers.Remove(key);
    }

    internal Task Stop() => Remove(containers.Keys.ToArray());
    public async ValueTask DisposeAsync()
    {
        Probe.Dispose();
        fixture.Dispose();
        try { await Stop(); }
        finally
        {
            if (recoveryNetwork != null) await Run("docker", "network", "rm", recoveryNetwork);
            Directory.Delete(root, recursive: true);
        }
    }
}
