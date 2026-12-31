using System.Text;
using ControllerRuntime.Client;
using ControllerRuntime.Metrics;
using ControllerRuntime.Reconcile;
using ControllerRuntime.Recorder;
using k8s.Models;
using KubeMachinery.Schema;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Metrics;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Tests.Execution;
using ValkeyCube.Tests.Observation;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

internal sealed class FakeTimeProvider : TimeProvider
{
    private DateTimeOffset time = DateTimeOffset.Parse("2026-01-01T00:00:00Z");
    public override DateTimeOffset GetUtcNow() => time;
    internal void Advance(double seconds) => time = time.AddSeconds(seconds);
}

internal sealed class TopologyFixture : IValkeyNodeProbe, IDisposable
{
    internal readonly InMemoryFakeClient Client;
    internal readonly FakeTimeProvider Clock = new();
    internal readonly FakeTransport Wire = new();
    internal readonly FakeEventRecorder Events;
    internal readonly MetricsRegistry Registry = new(ValkeyOperatorMetrics.MeterName);
    private readonly ValkeyOperatorMetrics metrics = new();
    internal readonly IReconciler Controller;
    internal readonly WorkloadTarget Target;
    internal static readonly NamespacedName Key = new("ns", "db");
    internal bool Failover;
    internal bool SplitVotes;
    internal Func<int, SentinelReadings, SentinelReadings>? VoterView { get; set; }
    internal readonly HashSet<int> Unreachable = [];
    internal bool EmptyFormerPrimary;
    internal Func<int, ClusterReadings, ClusterReadings>? ClusterView { get; set; }
    private readonly Dictionary<int, int> readerShards = [];
    internal CertificateIdentity? PeerIdentity { get; set; }
    internal bool Secondary { get; set; }
    internal int Used = 50;
    internal string? Timeout { get; set; }
    private readonly bool cluster;
    private string? loadedAcl;
    internal readonly Dictionary<int, string> StaleAcls = [];
    internal readonly Dictionary<int, string> RunIds = [];

    internal TopologyFixture(bool cluster = true, IRestMapper? mapper = null, ValkeyClusterSpec? spec = null)
    {
        this.cluster = cluster;
        var scheme = Scheme.CreateDefault();
        GroupVersionInfo.AddToScheme(scheme);
        Events = new(scheme);
        var builder = new FakeClientBuilder().WithScheme(scheme);
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (!Directory.Exists(Path.Combine(dir.FullName, "config/crd/bases"))) dir = dir.Parent!;
        foreach (var file in Directory.GetFiles(Path.Combine(dir.FullName, "config/crd/bases"), "*.yaml"))
            builder.WithCrdYaml(File.ReadAllText(file));
        var meta = new V1ObjectMeta { Name = "db", NamespaceProperty = "ns", Uid = "target", Generation = 1 };
        var root = new ValkeyCluster { Metadata = meta, Spec = spec ?? new() { Tls = new() { Enabled = false } } };
        var sentinel = new ValkeySentinel { Metadata = meta, Spec = new() { Tls = new() { Enabled = false } } };
        Target = cluster ? new(root) : new(sentinel);
        if (cluster) builder.WithObjects(root);
        else builder.WithObjects(sentinel);
        for (int i = 0; i < 3; i++)
            builder.WithObjects(new V1Node
            {
                Metadata = new()
                {
                    Name = $"node{i}",
                    Labels =
                new Dictionary<string, string> { [Target.Placement.TopologyKey] = $"zone{i}" }
                }
            });
        Client = builder.Build();
        Controller = cluster
            ? new ValkeyClusterReconciler(Client, scheme, probe: this, restMapper: mapper, eventRecorder: Events,
                timeProvider: Clock, transport: Wire, metrics: metrics)
            : new ValkeySentinelReconciler(Client, scheme, probe: this, restMapper: mapper, eventRecorder: Events,
                timeProvider: Clock, transport: Wire, metrics: metrics);
        Wire.Nodes = Enumerable.Range(0, 6).Select(i => Node(i, false)).ToArray();
        Wire.Role = cluster ? null : new RoleInfo.Primary(0, []);
        Wire.OnSend = async command =>
        {
            if (command == "acl") loadedAcl = Encoding.UTF8.GetString((await Acl()).Data["users.acl"]);
        };
    }

    internal Task<ValkeyCluster> Cluster() => Client.GetAsync<ValkeyCluster>(Key);
    internal Task<ValkeySentinel> Sentinel() => Client.GetAsync<ValkeySentinel>(Key);
    internal Task<V1Secret> Acl() => Client.GetAsync<V1Secret>(new("ns", Target.Names.Acl));
    internal Task<ReconcileResult> Turn() => Controller.ReconcileAsync(new(Key));

    internal static async Task ScaleReaders(InMemoryFakeClient client, WorkloadTarget target, string mode, int count)
    {
        async Task Update<T>(T root) where T : class, k8s.IKubernetesObject<V1ObjectMeta>
        {
            await client.UpdateAsync(root);
            if (mode == ValkeyReaderScaleModes.Fixed) return;
            var scale = client.SubResource("scale");
            var desired = await scale.GetAsync<T, V1Scale>(root);
            desired.Spec.Replicas = count;
            await scale.UpdateAsync(root, desired, new() { FieldManager = "kube-controller-manager" });
        }

        var key = new NamespacedName(target.Namespace, target.Names.Name);
        if (target.Names.IsCluster)
        {
            var root = await client.GetAsync<ValkeyCluster>(key);
            root.Spec!.ReaderScaleMode = mode;
            if (mode == ValkeyReaderScaleModes.Fixed) root.Spec.ReadReplicas = count;
            await Update(root);
        }
        else
        {
            var root = await client.GetAsync<ValkeySentinel>(key);
            root.Spec!.ReaderScaleMode = mode;
            if (mode == ValkeyReaderScaleModes.Fixed) root.Spec.ReadReplicas = count;
            await Update(root);
        }
    }

    internal async Task Start()
    {
        await Turn();
        if (cluster) Assert.Contains("valkey.valkey-cube.io/finalizer", (await Cluster()).Metadata.Finalizers);
        else Assert.Contains("valkey.valkey-cube.io/finalizer", (await Sentinel()).Metadata.Finalizers);
        Assert.Empty(await Client.ListAsync<V1Pod>());
        await Turn();
    }

    internal async Task ReadyPods(int readyVoters = int.MaxValue)
    {
        foreach (var pvc in await Client.ListAsync<V1PersistentVolumeClaim>())
        {
            pvc.Status = new() { Phase = "Bound" };
            await Client.Status().UpdateAsync(pvc);
        }
        foreach (var pod in await Client.ListAsync<V1Pod>())
        {
            var labels = pod.Metadata.Labels;
            int i = int.Parse(labels[WorkloadLabels.Prefix + "member-id"]);
            if (labels[WorkloadLabels.Tier] == "reader")
            {
                // Core members and voters already occupy addresses 0 through 5.
                i += cluster ? 4 : 3;
                if (cluster) readerShards[i] = int.Parse(labels[WorkloadLabels.ShardId]);
            }
            else if (cluster) i += int.Parse(labels[WorkloadLabels.ShardId]) * 2;
            else if (labels[WorkloadLabels.Tier] == "sentinel")
            {
                if (i >= readyVoters) continue;
                i += 3;
            }
            pod.Spec.NodeName = $"node{i % 3}";
            await Client.UpdateAsync(pod);
            pod.Status = new() { Phase = "Running", PodIP = Ip(i), Conditions = [new() { Type = "Ready", Status = "True" }] };
            await Client.Status().UpdateAsync(pod);
        }
        loadedAcl = Encoding.UTF8.GetString((await Acl()).Data["users.acl"]);
    }

    internal async Task Bootstrap()
    {
        await Start();
        Assert.Equal(cluster ? 6 : 3, (await Client.ListAsync<V1Pod>()).Count);
        await ReadyPods();
        await Turn();
        if (!cluster)
        {
            Assert.Equal(6, (await Client.ListAsync<V1Pod>()).Count);
            Assert.True((await Acl()).Data.ContainsKey(PodBuilder.Bootstrap));
            await ReadyPods();
        }
        await Turn();
        await ReadEndpointSlices.Sync(Client, Target.Names.Read);
        await Turn();
        var phase = cluster ? (await Cluster()).Status!.Phase : (await Sentinel()).Status!.Phase;
        Assert.True(phase == "Ready", $"{phase} {string.Join(", ", Events.Events)} {string.Join(", ", Wire.Sent)}");
    }

    private static string Ip(int i) => ObservationFixture.Ip(i);
    private static string Id(int i) => (i + 1).ToString("x40");
    private int Leader(int i)
    {
        int shard = cluster ? readerShards.GetValueOrDefault(i, i / 2) : 0;
        return shard > 0 ? shard * 2 : Failover ? 1 : 0;
    }
    private ClusterNode Node(int i, bool joined)
    {
        bool primary = !joined || i == Leader(i);
        SlotRange range = i switch { < 2 => new(0, 5461), < 4 => new(5462, 10922), _ => new(10923, 16383) };
        return new(Id(i), Ip(i), [primary ? "master" : "slave"], primary ? null : Id(Leader(i)),
            Wire.Epoch, "connected", joined && primary ? [range] : [], []);
    }

    public Task<Observation<NodeReadings>> ProbeAsync(ProbeRequest request, CancellationToken ct = default)
    {
        int i = int.Parse(request.Endpoint.Host.Split('.')[3]) - 1;
        if (Unreachable.Contains(i))
            return Task.FromResult<Observation<NodeReadings>>(new Observation<NodeReadings>.Unreachable("probe timed out"));
        bool voter = request.Kind == ProbeKind.SentinelVoter;
        bool joined = Wire.Sent.Any(s => s.StartsWith(cluster ? "replicate " : "replicaof "));
        bool primary = !joined || i == Leader(i);
        var upstream = new ValkeyEndpoint(Ip(Leader(i)), 6379);
        RoleInfo role = voter ? new RoleInfo.Sentinel(["mymaster"]) :
            EmptyFormerPrimary && i == 0 ? new RoleInfo.Primary(0, []) : primary ?
            new RoleInfo.Primary(joined ? 100 : 0, []) : new RoleInfo.Replica(upstream, "connected", 95);
        var acl = voter ? ValkeyAclRenderer.RenderSentinel(request.Credentials, false) : StaleAcls.GetValueOrDefault(i, loadedAcl!);
        var users = acl.Split('\n', StringSplitOptions.RemoveEmptyEntries).Select(l => l.Split(' '))
            .ToDictionary(p => p[1], AclUserInfo? (p) => new(p[2] == "on", [p[2]],
                p.Where(t => t.StartsWith('#')).Select(t => t[1..]).ToArray(),
                string.Join(' ', p.Where(t => t[0] is '+' or '-')),
                string.Join(' ', p.Where(t => t.StartsWith('~'))),
                string.Join(' ', p.Where(t => t.StartsWith('&'))), []));
        Version version = new(9, 2, 2);
        var config = ValkeyConfigSchema.AllowedDataDirectives.ToDictionary(p => p.Key, p => p.Value.DefaultValue92);
        if (!voter) config["appendonly"] = "yes";
        config["appendfsync"] = "everysec";
        config["save"] = "";
        if (request.Tls != null) config["tls-auto-reload-interval"] = "60";
        if (Timeout != null) config["timeout"] = Timeout;
        var mode = voter ? "sentinel" : cluster ? "cluster" : "standalone";
        ClusterNode[] nodes = joined ? Enumerable.Range(0, 6).Concat(readerShards.Keys)
            .Where(n => !Wire.Sent.Contains("forget " + Id(n))).Select(n => Node(n, true)).ToArray() : [Node(i, false)];
        // An interrupted bootstrap can have slot owners before replica attachment.
        if (cluster && !joined && Wire.Nodes!.Any(n => n.Slots.Count > 0)) nodes = Wire.Nodes!;
        int assigned = nodes.Sum(n => n.Slots.Sum(r => r.End - r.Start + 1));
        var response = new NodeReadings(new("valkey", version, i, mode, null),
            new(version, RunIds.GetValueOrDefault(i, $"run{i}"), mode, 60),
            role, Secondary ? OperatorCredentialUsed.Secondary : OperatorCredentialUsed.Primary, AclUserSelection.Hash(acl), users,
            config, voter || cluster ? Id(i) : null,
            Replication: role switch
            {
                RoleInfo.Primary { Offset: 0 } => new("master", "test", 0, null, null, 0, null, null, null, null, []),
                RoleInfo.Primary => new("master", "test", 100, null, null, 1, null, null, null, null,
                    [new(new(Ip(i ^ 1), 6379), "online", 95, 1)]),
                RoleInfo.Replica => new("slave", "test", 95, 95, "up", 0, false, upstream, 0, null, []),
                _ => null
            },
            Memory: new(Used, Used, 100),
            Cluster: cluster ? new(new(joined ? "ok" : "fail", assigned, assigned, 0,
                Wire.Epoch, new Dictionary<string, string>()), nodes, [], []) : null,
            Sentinel: voter ? new(1, false, null, 0) : null,
            Voter: voter ? ObservationFixture.Vote(Ip(SplitVotes && i == 5 ? 1 : Leader(i))) : null);
        if (request.Tls != null) response = response with { PeerIdentity = PeerIdentity };
        if (VoterView != null && response.Voter != null)
            response = response with { Voter = VoterView(i, response.Voter) };
        if (ClusterView != null && response.Cluster != null)
            response = response with { Cluster = ClusterView(i, response.Cluster) };
        return Task.FromResult<Observation<NodeReadings>>(new Observation<NodeReadings>.Known(response));
    }

    internal void PromoteReplica()
    {
        Failover = true;
        Wire.Nodes = Enumerable.Range(0, 6).Select(i => Node(i, true)).ToArray();
    }

    public void Dispose()
    {
        metrics.Dispose();
        Registry.Dispose();
    }
}
