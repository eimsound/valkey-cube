using ControllerRuntime.Client;
using ControllerRuntime.Reconcile;
using k8s.Models;
using KubeMachinery.Schema;
using KubeMachinery.Serialization;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Storage;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

internal sealed class PeripheralFixture : IBackupArtifactStore, IDisposable
{
    internal readonly TopologyFixture F;
    internal InMemoryFakeClient Client => F.Client;
    internal readonly PeripheralOperationCoordinator Coordinator;
    internal readonly TransitionExecutor Executor;
    internal readonly IReconciler Backup, User, Restore, Schedule;
    internal readonly List<string> Deleted = [];
    internal string? Prefix, Expected;
    internal Func<BackupManifest, BackupManifest>? ModifyManifest;
    internal string SourceUid = "backup";
    internal string SourceTarget = "target";
    internal static readonly string Digest = new('a', 64);
    internal FakeTimeProvider Clock => F.Clock;

    internal PeripheralFixture(ValkeyClusterSpec? spec = null, IRestMapper? mapper = null, bool cluster = true,
        Func<TopologyFixture, IValkeyNodeProbe>? probe = null, ObservationOptions? observationOptions = null)
    {
        observationOptions ??= new();
        F = new(cluster, mapper, spec, observationOptions);
        Executor = new(new(Client, Clock), F.Wire);
        Coordinator = new(Executor, observationOptions.ClusterDomain);
        var scheme = ((IKubeClient)Client).Scheme;
        var observer = probe?.Invoke(F) ?? F;
        User = new ValkeyUserReconciler(Client, scheme, null, Client, Coordinator, observer, F.Events, clock: Clock);
        Backup = new ValkeyBackupReconciler(Client, scheme, null, Client, Coordinator, observer, mapper, this, F.Events, clock: Clock);
        Restore = new ValkeyRestoreReconciler(Client, scheme, null, Client, Coordinator, observer, this, F.Events, clock: Clock);
        Schedule = new ValkeyScheduledBackupReconciler(Client, scheme, null, Client, F.Events, clock: Clock);
    }

    internal static V1ObjectMeta Meta(string name) => new() { Name = name, NamespaceProperty = "ns", Uid = name, Generation = 1 };
    internal static ValkeyTargetReference Target() => new() { Name = "db" };
    internal static ValkeyBackup NewBackup(string name = "backup") => new()
    {
        Metadata = Meta(name),
        Spec = new() { TargetRef = Target(), Destination = new() { S3 = new() { Bucket = "store", Prefix = "/daily/" } } }
    };

    internal async Task<ReconcileResult> Run(IReconciler controller, string name, int turns = 1)
    {
        ReconcileResult result = ReconcileResult.Empty;
        for (int i = 0; i < turns; i++) result = await controller.ReconcileAsync(new("ns", name));
        return result;
    }

    internal Task<T> Read<T>(string name) where T : class, k8s.IKubernetesObject<V1ObjectMeta> => Client.GetAsync<T>(new("ns", name));

    internal async Task<Corev1Event[]> Denials() => (await Client.ListAsync<Corev1Event>())
        .Where(e => e.Reason == "AclAuthenticationDenied").ToArray();

    internal async Task Pause(bool value)
    {
        var root = await F.Cluster();
        root.Spec!.Maintenance.Paused = value;
        await Client.UpdateAsync(root);
    }

    public Task<DownloadedManifestResult> DownloadManifestAsync(string ns, ValkeyS3DestinationSpec s3, string isolatedPrefix,
        string? expectedManifestSha256, CancellationToken ct)
    {
        Assert.Equal("ns", ns);
        Prefix = isolatedPrefix;
        Expected = expectedManifestSha256;
        SlotRange[] ranges = [new(0, 5461), new(5462, 10922), new(10923, 16383)];
        var shards = ranges.Select((range, i) => new ShardBackupArtifact(i.ToString(), $"{i}.rdb", 100, Digest,
            new string('b', 40), 0, [range])).ToArray();
        var manifest = new BackupManifest(ValkeyToolContract.ContractVersion, SourceUid, SourceTarget, Clock.GetUtcNow(),
            ValkeyToolContract.ClusterTopology, 3, shards);
        return Task.FromResult(new DownloadedManifestResult(ModifyManifest?.Invoke(manifest) ?? manifest, Digest));
    }

    public Task DeleteBackupPrefixAsync(string ns, ValkeyS3DestinationSpec s3, string isolatedPrefix, CancellationToken ct)
    {
        Deleted.Add(isolatedPrefix);
        return Task.CompletedTask;
    }

    public void Dispose() => F.Dispose();
}

// TopologyFixture registers process-wide observable meters for the same namespace and target as T7A.
[CollectionDefinition("Peripheral controllers", DisableParallelization = true)]
public sealed class PeripheralControllerCollection;

[Collection("Peripheral controllers")]
public sealed class PeripheralLifecycleTests
{
    [Fact]
    public void KubernetesTimesPreserveTheInstant()
    {
        var utc = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        Assert.Equal(new DateTimeOffset(utc), Peripheral.Utc(utc.ToLocalTime()));
        Assert.Equal(new DateTimeOffset(utc), Peripheral.Utc(DateTime.SpecifyKind(utc, DateTimeKind.Unspecified)));
    }

    private sealed class TargetReader(object target) : IReader
    {
        public Task<T> GetAsync<T>(NamespacedName key, CancellationToken cancellationToken = default)
            where T : class, k8s.IKubernetesObject<V1ObjectMeta> => Task.FromResult((T)target);

        public Task<IReadOnlyList<T>> ListAsync<T>(ListOptions? options = null, CancellationToken cancellationToken = default)
            where T : class, k8s.IKubernetesObject<V1ObjectMeta> => throw new NotSupportedException();
    }

    [Fact]
    public async Task MissingOrIncompleteTargetsAreUnresolved()
    {
        const string malformed = """{"metadata":{"name":"db","namespace":"ns","uid":"db"},"spec":null}""";
        var cluster = Assert.IsType<ValkeyCluster>(KubeJsonSerializer.Deserialize<ValkeyCluster>(malformed));
        var sentinel = Assert.IsType<ValkeySentinel>(KubeJsonSerializer.Deserialize<ValkeySentinel>(malformed));
        var clusterReader = new TargetReader(cluster);
        var sentinelReader = new TargetReader(sentinel);
        var reference = new ValkeyTargetReference { Name = "db", Kind = ValkeyTargetKinds.ValkeySentinel };
        Assert.Null(await clusterReader.ResolveAsync("ns", null, default));
        Assert.Null(await clusterReader.ResolveAsync("ns", new() { Name = " " }, default));
        Assert.Null(await clusterReader.ResolveAsync("ns", PeripheralFixture.Target(), default));
        Assert.Null(await sentinelReader.ResolveAsync("ns", reference, default));
        cluster.Spec = new();
        sentinel.Spec = new();
        cluster.Metadata.Uid = sentinel.Metadata.Uid = " ";
        Assert.Null(await clusterReader.ResolveAsync("ns", PeripheralFixture.Target(), default));
        Assert.Null(await sentinelReader.ResolveAsync("ns", reference, default));
    }

    [Fact]
    public async Task ConvenienceConstructorsIgnoreMissingResources()
    {
        using var f = new PeripheralFixture();
        var scheme = ((IKubeClient)f.Client).Scheme;
        IReconciler[] controllers = [
            new ValkeyUserReconciler(f.Client, scheme), new ValkeyBackupReconciler(f.Client, scheme),
            new ValkeyRestoreReconciler(f.Client, scheme), new ValkeyScheduledBackupReconciler(f.Client, scheme)
        ];
        foreach (var controller in controllers)
            Assert.Equal(ReconcileResult.Empty, await f.Run(controller, "missing"));
    }
}
