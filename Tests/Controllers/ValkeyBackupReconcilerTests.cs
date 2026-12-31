using System.Net.Sockets;
using System.Net;
using System.Security.Cryptography;
using System.Text.Json.Nodes;
using System.Text.Json;
using ControllerRuntime.Client;
using KubeMachinery.Schema;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads.Jobs;
using ValkeyCube.Workloads;
using Xunit;
using k8s.Models;
using static ValkeyCube.Tests.Controllers.PeripheralFixture;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class ValkeyBackupReconcilerTests
{
    private sealed class Mapper : IRestMapper
    {
        public ValueTask<RestMapping?> TryMapAsync(GroupVersionKind gvk, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<RestMapping?>(new(gvk, new(gvk.Group, gvk.Version, "volumesnapshots"), ResourceScope.Namespaced));
        public ValueTask<RestMapping?> TryMapAsync(GroupVersionResource gvr, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public void Reset() { }
    }

    [Fact]
    public async Task TwoCompletedPreview2BackupPodsDoNotBlockReaderScaleOut()
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        foreach (var name in new[] { "first", "second" })
        {
            var backup = NewBackup(name);
            var job = WorkloadNaming.BackupJob(name, backup.Metadata.Uid);
            var pod = new V1Pod { Metadata = Meta(job + "-pod"), Spec = new() { Containers = [new() { Name = "upload" }] } };
            pod.Metadata.Labels = WorkloadLabels.ForBackup(f.Target, backup);
            pod.Metadata.OwnerReferences = [new() { ApiVersion = "batch/v1", Kind = "Job", Name = job, Uid = job, Controller = true }];
            await f.Client.CreateAsync(pod);
            pod.Status = new() { Phase = "Succeeded" };
            await f.Client.Status().UpdateAsync(pod);
        }

        var root = await f.Cluster();
        root.Spec!.ReadersPerShard = 1;
        await f.Client.UpdateAsync(root);
        await f.Turn();

        Assert.Equal("ReaderScale", (await f.Cluster()).Status!.Operation!.Kind);
        var pods = await f.Client.ListAsync<V1Pod>();
        Assert.Equal(3, pods.Count(p => p.Metadata.Labels.TryGetValue(WorkloadLabels.Tier, out var tier) && tier == "reader"));
        Assert.Equal(2, pods.Count(p => p.Status?.Phase == "Succeeded"));
    }

    [Theory]
    [InlineData("success", false)]
    [InlineData("success", true)]
    [InlineData("epoch", false)]
    [InlineData("job", false)]
    [InlineData("manifest", false)]
    [InlineData("wrongShard", false)]
    [InlineData("timeout", false)]
    [InlineData("cancel", false)]
    public async Task RdbBarrierAndArtifactLifecycle(string outcome, bool delete)
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        var backup = NewBackup();
        backup.Spec!.TtlSeconds = 3600;
        if (delete) backup.Spec.ArtifactRetentionPolicy = "Delete";
        await f.Client.CreateAsync(backup);
        await f.Pause(true);
        await f.Run(f.Backup, "backup", 2);
        Assert.Empty(await f.Client.ListAsync<V1Job>());
        Assert.Equal("TargetPaused", (await f.Read<ValkeyBackup>("backup")).Status!.Conditions![0].Reason);
        await f.Pause(false);
        await f.Run(f.Backup, "backup", 2);
        backup = await f.Read<ValkeyBackup>("backup");
        Assert.Equal("Running", backup.Status!.Phase);
        Assert.Equal("target", backup.Status.TargetUid);
        f.SourceUid = backup.Metadata.Uid;
        var prefix = "daily/" + f.SourceUid;
        Assert.Equal(f.SourceUid, backup.Status.BackupId);
        Assert.Equal("BackupBarrier", (await f.F.Cluster()).Status!.Operation!.Kind);
        var job = Assert.Single(await f.Client.ListAsync<V1Job>());
        Assert.Equal(4, job.Spec.Template.Spec.InitContainers.Count);
        Assert.Equal("verify-rdb", job.Spec.Template.Spec.InitContainers.Last().Name);
        Assert.Equal("upload", job.Spec.Template.Spec.Containers.Single().Name);
        Assert.Equal(3600L, job.Spec.ActiveDeadlineSeconds);
        if (outcome == "timeout")
        {
            var worker = new V1Pod { Metadata = Meta("stuck"), Spec = job.Spec.Template.Spec };
            worker.Metadata.Labels = job.Spec.Template.Metadata.Labels;
            await f.Client.CreateAsync(worker);
            f.Clock.Advance(3601);
            await f.Run(f.Backup, "backup");
            Assert.Empty(await f.Client.ListAsync<V1Job>());
            Assert.NotEqual("Failed", (await f.F.Cluster()).Status!.Operation!.Phase);
            await f.Client.DeleteAsync(worker);
            await f.Run(f.Backup, "backup");
            Assert.Equal("Failed", (await f.F.Cluster()).Status!.Operation!.Phase);
            Assert.Equal("BackupDeadlineExceeded", (await f.Read<ValkeyBackup>("backup")).Status!.Conditions![0].Reason);
            return;
        }
        if (outcome == "cancel")
        {
            await f.Client.DeleteAsync(backup);
            await f.Run(f.Backup, "backup");
            Assert.Equal("Failed", (await f.F.Cluster()).Status!.Operation!.Phase);
            Assert.Empty(await f.Client.ListAsync<V1Job>());
            return;
        }

        var pod = new V1Pod { Metadata = Meta("capture"), Spec = job.Spec.Template.Spec };
        pod.Metadata.Labels = job.Spec.Template.Metadata.Labels;
        await f.Client.CreateAsync(pod);
        pod.Status = new()
        {
            InitContainerStatuses = job.Spec.Template.Spec.InitContainers.Select(c => new V1ContainerStatus
            { Name = c.Name, State = new() { Terminated = new() { ExitCode = 0 } } }).ToList()
        };
        await f.Client.Status().UpdateAsync(pod);
        await f.Run(f.Backup, "backup");
        Assert.Equal("Uploading", (await f.Read<ValkeyBackup>("backup")).Status!.Phase);
        var summary = new ToolUploadSummary(1, f.SourceUid, "target", prefix + "/backup-manifest.json", Digest, 300, 3);
        pod.Status.ContainerStatuses = [new() { Name = "upload", State = new() { Terminated = new()
        {
            ExitCode = outcome == "job" ? 5 : 0, Message = outcome == "job" ? "storage error" :
                JsonSerializer.Serialize(summary, ProtocolJsonContext.Default.ToolUploadSummary)
        } } }];
        await f.Client.Status().UpdateAsync(pod);
        job.Status = outcome == "job" ? new() { Failed = 1 } : new() { Succeeded = 1 };
        await f.Client.Status().UpdateAsync(job);
        if (outcome == "epoch") f.F.Wire.Epoch++;
        if (outcome == "manifest") f.SourceUid = "another";
        if (outcome == "wrongShard")
            f.ModifyManifest = m => m with { Shards = [m.Shards[0], m.Shards[1], m.Shards[2] with { ShardId = "7" }] };
        var result = await f.Run(f.Backup, "backup");
        var done = await f.Read<ValkeyBackup>("backup");
        Assert.Equal(outcome == "success" ? "Succeeded" : "Failed", done.Status!.Phase);
        Assert.Equal(done.Status.Phase, (await f.F.Cluster()).Status!.Operation!.Phase);
        Assert.NotNull(done.Status.CompletedAt);
        if (outcome == "job") Assert.Contains("code 5", done.Status.Conditions![0].Message);
        if (outcome == "success")
        {
            Assert.Equal(Digest, f.Expected);
            Assert.Equal(prefix, f.Prefix);
            Assert.Equal(Digest, done.Status.ManifestSha256);
            Assert.Equal(summary.ManifestKey, done.Status.ManifestPath);
            Assert.Equal(300, done.Status.TotalBytes);
            Assert.Equal(3, done.Status.ShardCount);
            Assert.Equal(TimeSpan.FromHours(1), result.RequeueAfter);
            f.Clock.Advance(3600);
            await f.Run(f.Backup, "backup", 2);
            Assert.Empty(await f.Client.ListAsync<ValkeyBackup>());
            Assert.Empty(await f.Client.ListAsync<V1Job>());
            if (delete) Assert.Equal(prefix, Assert.Single(f.Deleted));
            else Assert.Empty(f.Deleted);
        }
    }

    [Fact]
    public async Task ReleasedBackupRecoversVerifiedArtifactsAfterDeadline()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        var backup = NewBackup();
        await f.Client.CreateAsync(backup);
        f.SourceUid = backup.Metadata.Uid;
        await f.Run(f.Backup, "backup", 3);
        var job = Assert.Single(await f.Client.ListAsync<V1Job>());
        job.Status = new() { Succeeded = 1 };
        await f.Client.Status().UpdateAsync(job);
        await f.Run(f.Backup, "backup");
        backup = await f.Read<ValkeyBackup>("backup");
        Assert.Equal("Succeeded", backup.Status!.Phase);
        Assert.Equal("Succeeded", (await f.F.Cluster()).Status!.Operation!.Phase);

        // Simulate losing the final status write after the target recorded the release.
        backup.Status.Phase = "Verifying";
        backup.Status.CompletedAt = null;
        backup.Status.Conditions = null;
        await f.Client.Status().UpdateAsync(backup);
        f.Clock.Advance(3601);
        await f.Run(f.Backup, "backup");

        var recovered = (await f.Read<ValkeyBackup>("backup")).Status!;
        Assert.Equal("Succeeded", recovered.Phase);
        Assert.NotNull(recovered.CompletedAt);
        Assert.Equal(3, recovered.ShardCount);
        Assert.Equal($"daily/{backup.Metadata.Uid}/{ValkeyToolContract.BackupManifestFileName}", recovered.ManifestPath);
        Assert.Equal(Digest, recovered.ManifestSha256);
        Assert.Equal(300, recovered.TotalBytes);
        Assert.Equal(ValkeyToolContract.SupportedRdbMagic, recovered.RdbFormat);
        Assert.Equal(job.Metadata.Uid, Assert.Single(await f.Client.ListAsync<V1Job>()).Metadata.Uid);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task SnapshotProjectionAndRetention(bool mapped, bool delete)
    {
        using var f = new PeripheralFixture(mapper: mapped ? new Mapper() : null);
        await f.F.Bootstrap();
        var backup = NewBackup();
        backup.Spec!.Method = ValkeyBackupMethods.VolumeSnapshot;
        backup.Spec.Destination = new() { VolumeSnapshot = new() };
        if (delete) backup.Spec.ArtifactRetentionPolicy = "Delete";
        await f.Client.CreateAsync(backup);
        await f.Run(f.Backup, "backup", 3);
        var current = await f.Read<ValkeyBackup>("backup");
        if (!mapped)
        {
            Assert.Equal("VolumeSnapshotCrdNotInstalled", current.Status!.Conditions![0].Reason);
            Assert.NotEqual("BackupBarrier", (await f.F.Cluster()).Status!.Operation!.Kind);
            return;
        }
        Assert.Equal("Verifying", current.Status!.Phase);
        var gvk = VolumeSnapshotProjector.VolumeSnapshot;
        var snapshots = await f.Client.ListAsync(gvk);
        Assert.Equal(3, snapshots.Count);
        foreach (var item in snapshots)
        {
            item.Content["status"] = new JsonObject { ["readyToUse"] = true, ["restoreSize"] = delete ? "2Gi" : "bad" };
            await f.Client.UpdateAsync(item);
        }
        await f.Run(f.Backup, "backup");
        current = await f.Read<ValkeyBackup>("backup");
        Assert.Equal("Succeeded", current.Status!.Phase);
        Assert.Equal(3, current.Status.ShardCount);
        Assert.Equal(delete ? 6L << 30 : (long?)null, current.Status.TotalBytes);
        Assert.Equal("Succeeded", (await f.F.Cluster()).Status!.Operation!.Phase);
        await f.Client.DeleteAsync(current);
        await f.Run(f.Backup, "backup");
        Assert.Equal(delete ? 0 : 3, (await f.Client.ListAsync(gvk)).Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LiveStoreReadsDedicatedCredentialsAndVerifiesManifest(bool session)
    {
        using var f = new PeripheralFixture();
        using var socket = new TcpListener(IPAddress.Loopback, 0);
        socket.Start();
        var endpoint = $"http://{socket.LocalEndpoint}/";
        socket.Stop();
        using var listener = new HttpListener();
        listener.Prefixes.Add(endpoint);
        listener.Start();
        var s3 = new ValkeyS3DestinationSpec { Bucket = "bucket", Endpoint = endpoint, ForcePathStyle = true, CredentialsSecretName = "keys" };
        var data = new Dictionary<string, byte[]> { ["accessKeyId"] = "access"u8.ToArray(), ["secretAccessKey"] = "secret"u8.ToArray() };
        if (session) data["sessionToken"] = "token"u8.ToArray();
        await f.Client.CreateAsync(new V1Secret { Metadata = Meta("keys"), Data = data });
        var store = new LiveBackupArtifactStore(f.Client);
        await Assert.ThrowsAsync<ArgumentException>(() => store.DeleteBackupPrefixAsync("ns", s3, "///", default));
        var manifest = (await f.DownloadManifestAsync("ns", s3, "folder", null, default)).Manifest;
        var json = JsonSerializer.SerializeToUtf8Bytes(manifest, ProtocolJsonContext.Default.BackupManifest);
        var digest = Convert.ToHexStringLower(SHA256.HashData(json));
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var download = store.DownloadManifestAsync("ns", s3, "folder", digest, timeout.Token);
        var context = await listener.GetContextAsync().WaitAsync(timeout.Token);
        Assert.Equal("/bucket/folder/backup-manifest.json", context.Request.Url!.AbsolutePath);
        Assert.Equal(session ? "token" : null, context.Request.Headers["x-amz-security-token"]);
        context.Response.Close(json, false);
        Assert.Equal(digest, (await download).ManifestSha256);
    }

    [Fact]
    public async Task NeverAdoptOrDeleteForeignJob()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        var backup = NewBackup();
        await f.Client.CreateAsync(backup);
        var jobName = WorkloadNaming.BackupJob("backup", backup.Metadata.Uid);
        await f.Client.CreateAsync(new V1Job { Metadata = Meta(jobName) });
        await f.Run(f.Backup, "backup", 3);
        backup = await f.Read<ValkeyBackup>("backup");
        Assert.Equal("ForeignJob", backup.Status!.Conditions![0].Reason);
        await f.Client.DeleteAsync(backup);
        await f.Run(f.Backup, "backup");
        Assert.Single(await f.Client.ListAsync<V1Job>());
    }
}
