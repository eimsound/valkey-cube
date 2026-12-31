using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Tests.Observation;
using ValkeyCube.Workloads;
using Xunit;
using k8s.Models;
using static ValkeyCube.Tests.Controllers.PeripheralFixture;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class ValkeyRestoreReconcilerTests
{
    private static ValkeyClusterSpec Destination() => new()
    {
        Shards = 5,
        Tls = new() { Enabled = false },
        Bootstrap = new() { RestoreName = "restore" }
    };

    private static async Task Create(PeripheralFixture f, bool external, string? expected = null)
    {
        var spec = new ValkeyRestoreSpec { TargetRef = Target(), ExpectedManifestSha256 = expected };
        if (external)
            spec.ExternalSource = new()
            {
                S3 = new() { Bucket = "store", Prefix = "/daily/" },
                ManifestKey = "daily/backup/backup-manifest.json"
            };
        else
        {
            spec.BackupName = "backup";
            var backup = NewBackup();
            await f.Client.CreateAsync(backup);
            f.SourceUid = backup.Metadata.Uid;
            f.SourceTarget = "old";
            backup.Status = new()
            {
                Phase = "Succeeded",
                TargetUid = f.SourceTarget,
                ShardCount = 3,
                ManifestSha256 = Digest,
                ManifestPath = "daily/backup/backup-manifest.json"
            };
            await f.Client.Status().UpdateAsync(backup);
        }
        await f.Client.CreateAsync(new ValkeyRestore { Metadata = Meta("restore"), Spec = spec });
    }

    [Theory]
    [InlineData("prod/backups/b1", "backup-manifest.json", "prod/backups/b1")]
    [InlineData("/prod/backups/b1/", "/backup-manifest.json", "prod/backups/b1")]
    [InlineData("prod/backups", "b1/backup-manifest.json", "prod/backups/b1")]
    [InlineData("prod/backups", "prod/backups/b1/backup-manifest.json", "prod/backups/b1")]
    [InlineData("/", "b1/backup-manifest.json", "b1")]
    [InlineData(null, "b1/backup-manifest.json", "b1")]
    public async Task ExternalManifestAndRestoreContainersUseSamePrefix(string? root, string key, string expected)
    {
        using var f = new PeripheralFixture(Destination());
        using var port = new TcpListener(IPAddress.Loopback, 0);
        port.Start();
        var endpoint = $"http://{port.LocalEndpoint}/";
        port.Stop();
        using var listener = new HttpListener();
        listener.Prefixes.Add(endpoint);
        listener.Start();
        await f.Client.CreateAsync(new V1Secret
        {
            Metadata = Meta("s3"),
            Data = new Dictionary<string, byte[]>
            {
                [ValkeyToolContract.S3AccessKeyIdSecretKey] = "access"u8.ToArray(),
                [ValkeyToolContract.S3SecretAccessKeySecretKey] = "secret"u8.ToArray()
            }
        });
        var s3 = new ValkeyS3DestinationSpec
        {
            Bucket = "store",
            Prefix = root,
            Endpoint = endpoint,
            ForcePathStyle = true,
            CredentialsSecretName = "s3"
        };
        await f.Client.CreateAsync(new ValkeyRestore
        {
            Metadata = Meta("restore"),
            Spec = new() { TargetRef = Target(), ExternalSource = new() { S3 = s3, ManifestKey = key } }
        });
        var manifest = (await f.DownloadManifestAsync("ns", s3, expected, null, default)).Manifest;
        var json = JsonSerializer.SerializeToUtf8Bytes(manifest, ProtocolJsonContext.Default.BackupManifest);
        var restore = new ValkeyRestoreReconciler(f.Client, ((IKubeClient)f.Client).Scheme, null, f.Client,
            f.Coordinator, f.F, new LiveBackupArtifactStore(f.Client), clock: f.Clock);
        await f.F.Start();
        await f.Run(restore, "restore", 2);
        // Both initial verification and staging must read the same object.
        for (int i = 0; i < 2; i++)
        {
            var turn = f.Run(restore, "restore");
            var request = await listener.GetContextAsync().WaitAsync(TimeSpan.FromSeconds(5));
            request.Response.Close(json, false);
            await turn;
            Assert.Equal($"/store/{expected}/{ValkeyToolContract.BackupManifestFileName}", request.Request.Url!.AbsolutePath);
        }
        var containers = (await f.Client.ListAsync<V1Pod>()).SelectMany(p => p.Spec.InitContainers ?? [])
            .Where(c => c.Name == "restore").ToArray();
        Assert.Equal(3, containers.Length);
        foreach (var container in containers)
        {
            var index = container.Args.IndexOf(ValkeyToolContract.S3PrefixFlag);
            Assert.True(index >= 0);
            Assert.Equal(expected, container.Args[index + 1]);
        }
    }

    [Theory]
    [InlineData("/", "backup-manifest.json")]
    [InlineData("prod/../b1", "backup-manifest.json")]
    [InlineData("prod", "./b1/backup-manifest.json")]
    [InlineData("prod", @"b1\x/backup-manifest.json")]
    public async Task InvalidManifestDirectoryFailsBeforeDownload(string root, string key)
    {
        using var f = new PeripheralFixture(Destination());
        await f.Client.CreateAsync(new ValkeyRestore
        {
            Metadata = Meta("restore"),
            Spec = new()
            {
                TargetRef = Target(),
                ExternalSource = new() { S3 = new() { Bucket = "store", Prefix = root }, ManifestKey = key }
            }
        });
        await f.Run(f.Restore, "restore", 3);
        Assert.Equal("InvalidManifestSource", (await f.Read<ValkeyRestore>("restore")).Status!.Conditions![0].Reason);
        Assert.Null(f.Prefix);
    }

    [Theory]
    [InlineData(true, 3)]
    [InlineData(true, 2)]
    [InlineData(false, 3)]
    public async Task MissingWholeShardFailsBeforeLockOrDataCreation(bool external, int declaredCount)
    {
        using var f = new PeripheralFixture(Destination());
        await Create(f, external);
        await f.F.Start();
        f.ModifyManifest = m => m with { ExpectedShardCount = declaredCount, Shards = [m.Shards[0], m.Shards[2]] };
        await AssertRejected(f);
    }

    [Fact]
    public async Task ReferencedBackupCountMustMatchEvenWithFullSlotCoverage()
    {
        using var f = new PeripheralFixture(Destination());
        await Create(f, false);
        await f.F.Start();
        f.ModifyManifest = m => m with
        {
            ExpectedShardCount = 2,
            Shards = [m.Shards[0], m.Shards[1] with { Slots = [new(5462, 16383)] }]
        };
        await AssertRejected(f);
    }

    [Fact]
    public async Task ExternalSentinelCannotStandInForCluster()
    {
        using var f = new PeripheralFixture(Destination());
        await Create(f, true);
        await f.F.Start();
        f.ModifyManifest = m => m with
        {
            SourceTopology = ValkeyToolContract.SentinelTopology,
            ExpectedShardCount = 1,
            Shards = [m.Shards[0] with { Slots = [] }]
        };
        await AssertRejected(f);
    }

    private static async Task AssertRejected(PeripheralFixture f)
    {
        await f.Run(f.Restore, "restore", 4);
        var status = (await f.Read<ValkeyRestore>("restore")).Status!;
        Assert.Equal("Failed", status.Phase);
        Assert.Equal("InvalidManifest", status.Conditions![0].Reason);
        Assert.Null(status.VerifiedManifestSha256);
        Assert.Null((await f.F.Cluster()).Status?.Operation);
        Assert.Empty(await f.Client.ListAsync<V1Pod>());
        Assert.Empty(await f.Client.ListAsync<V1PersistentVolumeClaim>());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RestoreThreeShardsIntoFive(bool external)
    {
        FiveShardProbe probe = null!;
        using var f = new PeripheralFixture(Destination(), probe: fixture => probe = new(fixture));
        var topology = new ValkeyClusterReconciler(f.Client, ((IKubeClient)f.Client).Scheme,
            executor: f.Executor, probe: probe, timeProvider: f.Clock);
        Task Turn() => topology.ReconcileAsync(new(TopologyFixture.Key));
        Task<ValkeyRestore> Read() => f.Read<ValkeyRestore>("restore");
        await Create(f, external);
        await f.Run(f.Restore, "restore", 3);
        Assert.Equal("AwaitingTargetCredentials", (await Read()).Status!.Conditions![0].Reason);
        Assert.Equal("daily/backup", f.Prefix);
        Assert.Equal(external ? null : Digest, f.Expected);
        await Turn();
        await Turn();
        Assert.Empty(await f.Client.ListAsync<V1Pod>());
        await f.Pause(true);
        await f.Run(f.Restore, "restore");
        Assert.Equal("TargetPaused", (await Read()).Status!.Conditions![0].Reason);
        Assert.Null((await f.F.Cluster()).Status!.Operation);
        await f.Pause(false);
        await f.Run(f.Restore, "restore");
        var restore = await Read();
        Assert.Equal("Staging", restore.Status!.Phase);
        Assert.Equal(Digest, restore.Status.VerifiedManifestSha256);
        Assert.Equal(external ? null : f.SourceUid, restore.Status.SourceBackupUid);
        Assert.Equal(restore.Metadata.Uid, (await f.F.Cluster()).Status!.Operation!.RequestUid);
        var pods = await f.Client.ListAsync<V1Pod>();
        Assert.Equal(10, pods.Count);
        var staged = pods.Where(p => p.Spec.InitContainers?.Any(c => c.Name == "restore") == true).ToList();
        Assert.Equal(["0", "1", "2"], staged.Select(p => p.Metadata.Labels[WorkloadLabels.ShardId]).Order());
        foreach (var pod in staged)
        {
            Assert.Equal("0", pod.Metadata.Labels[WorkloadLabels.Prefix + "member-id"]);
            var args = pod.Spec.InitContainers.Single(c => c.Name == "restore").Args;
            Assert.Contains("daily/backup", args);
            Assert.Contains(Digest, args);
        }
        await f.F.ReadyPods();
        await f.Run(f.Restore, "restore");
        Assert.Equal("Reassembling", (await Read()).Status!.Phase);
        Assert.Equal(9, f.F.Wire.Sent.Count(c => c.StartsWith("meet ")));
        Assert.Equal(["add 0-5461", "add 5462-10922", "add 10923-16383"], f.F.Wire.Sent.Where(c => c.StartsWith("add ")));
        Assert.Equal(5, f.F.Wire.Sent.Count(c => c.StartsWith("replicate ")));
        await f.Run(f.Restore, "restore");
        var done = await Read();
        Assert.Equal("Succeeded", done.Status!.Phase);
        Assert.Equal(restore.Metadata.Uid, (await f.F.Cluster()).Status!.CompletedRestoreUid);
        await f.Run(f.Restore, "restore");
        Assert.Equal(done.Metadata.ResourceVersion, (await Read()).Metadata.ResourceVersion);

        // Full coverage initially leaves shards 3 and 4 empty. T7A seeds them via normal scale-out.
        for (int pass = 0; pass < 20; pass++)
        {
            await ReadEndpointSlices.Sync(f.Client, f.F.Target.Names.Client);
            await ReadEndpointSlices.Sync(f.Client, f.F.Target.Names.Read);
            await Turn();
            var status = (await f.F.Cluster()).Status!;
            if (status.Phase == "Ready") break;
            if (status.Operation is { Kind: "ShardScaleOut", Phase: "Verifying" } move) probe.CompleteMigration(move);
        }
        var final = (await f.F.Cluster()).Status!;
        Assert.True(final.Phase == "Ready", $"{final.Phase} {final.Conditions![0].Message} {string.Join(", ", f.F.Wire.Sent)}");
        Assert.Equal(5, final.ReadyShards);
        Assert.Equal(restore.Metadata.Uid, final.CompletedRestoreUid);
    }

    [Theory]
    [InlineData("TargetNotBoundToRestore")]
    [InlineData("ManifestDigestMismatch")]
    [InlineData("RestoreConflict")]
    [InlineData("deleted")]
    public async Task UnsafeRestoreIsRefusedOrAborted(string reason)
    {
        using var f = new PeripheralFixture(reason == "TargetNotBoundToRestore" ? null : Destination());
        await Create(f, false, reason == "ManifestDigestMismatch" ? new string('f', 64) : null);
        if (reason is "RestoreConflict" or "deleted") await f.F.Start();
        await f.Run(f.Restore, "restore", 4);
        if (reason == "deleted")
        {
            await f.Client.DeleteAsync(await f.Read<ValkeyRestore>("restore"));
            await f.Run(f.Restore, "restore");
            Assert.Empty(await f.Client.ListAsync<ValkeyRestore>());
            Assert.Equal("Failed", (await f.F.Cluster()).Status!.Operation!.Phase);
            return;
        }
        if (reason == "RestoreConflict")
        {
            var pod = (await f.Client.ListAsync<V1Pod>()).First(p => p.Spec.InitContainers?.Any(c => c.Name == "restore") == true);
            pod.Status = new() { InitContainerStatuses = [new() { Name = "restore", State = new() { Terminated = new() { ExitCode = 6 } } }] };
            await f.Client.Status().UpdateAsync(pod);
            await f.Run(f.Restore, "restore");
            Assert.Equal("Failed", (await f.F.Cluster()).Status!.Operation!.Phase);
        }
        else Assert.Empty(await f.Client.ListAsync<V1Pod>());
        var status = (await f.Read<ValkeyRestore>("restore")).Status!;
        Assert.Equal("Failed", status.Phase);
        Assert.NotNull(status.CompletedAt);
        Assert.Equal(reason, status.Conditions![0].Reason);
    }

    [Fact]
    public async Task RecreatedSourceCannotReplaceLockedBackup()
    {
        using var f = new PeripheralFixture(Destination());
        await Create(f, false);
        await f.Run(f.Restore, "restore", 2);
        await f.Client.DeleteAsync(await f.Read<ValkeyBackup>("backup"));
        await f.Client.CreateAsync(NewBackup());
        await f.Run(f.Restore, "restore");
        var status = (await f.Read<ValkeyRestore>("restore")).Status!;
        Assert.Equal("SourceBackupUidMismatch", status.Conditions![0].Reason);
        Assert.Equal(f.SourceUid, status.SourceBackupUid);
        Assert.Null(f.Prefix);
    }

    private sealed class FiveShardProbe : IValkeyNodeProbe
    {
        private readonly TopologyFixture fixture;
        private readonly int[] owners = Enumerable.Range(0, 16384).Select(i => i <= 5461 ? 0 : i <= 10922 ? 2 : 4).ToArray();

        internal FiveShardProbe(TopologyFixture fixture)
        {
            this.fixture = fixture;
            fixture.Wire.Nodes = Nodes(false);
        }

        private static string Id(int i) => (i + 1).ToString("x40");
        private ClusterNode[] Nodes(bool joined) => Enumerable.Range(0, 10).Select(i =>
        {
            bool primary = !joined || i % 2 == 0;
            List<SlotRange> slots = [];
            if (joined && primary)
                for (int start = 0; start < owners.Length; start++)
                    if (owners[start] == i)
                    {
                        int end = start;
                        while (end + 1 < owners.Length && owners[end + 1] == i) end++;
                        slots.Add(new(start, end));
                        start = end;
                    }
            return new ClusterNode(Id(i), ObservationFixture.Ip(i), [primary ? "master" : "slave"],
                primary ? null : Id(i - 1), fixture.Wire.Epoch, "connected", slots, []);
        }).ToArray();

        internal void CompleteMigration(ValkeyOperationRecord op)
        {
            int target = Enumerable.Range(0, 10).Single(i => Id(i) == op.TargetNativeId);
            foreach (var range in op.SlotRanges!)
            {
                var pair = range.Split('-').Select(int.Parse).ToArray();
                for (int i = pair[0]; i <= pair[1]; i++) owners[i] = target;
            }
            fixture.Wire.Nodes = Nodes(true);
        }

        public async Task<Observation<NodeReadings>> ProbeAsync(ProbeRequest request, CancellationToken ct = default)
        {
            var reading = ((Observation<NodeReadings>.Known)await fixture.ProbeAsync(request, ct)).Value;
            if (!fixture.Wire.Sent.Any(c => c.StartsWith("replicate "))) return new Observation<NodeReadings>.Known(reading);
            var nodes = fixture.Wire.Nodes!;
            if (nodes[0].Slots.Count == 0) fixture.Wire.Nodes = nodes = Nodes(true);
            return new Observation<NodeReadings>.Known(reading with
            {
                Cluster = reading.Cluster! with { Nodes = nodes }
            });
        }
    }
}
