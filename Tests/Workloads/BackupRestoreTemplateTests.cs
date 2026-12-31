using System.Globalization;
using System.Text.Json.Nodes;
using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Schema;
using KubeMachinery.Serialization;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Workloads;
using ValkeyCube.Workloads.Jobs;
using Xunit;
using static ValkeyCube.Protocol.ValkeyToolContract;
using static ValkeyCube.Tests.Workloads.BuilderTests;

namespace ValkeyCube.Tests.Workloads;

public sealed class BackupRestoreTemplateTests
{
    private const string Prefix = "isolated/backup-uid";
    private const string Manifest = "/spool/" + BackupManifestFileName;
    private static readonly string Version = ContractVersion.ToString(CultureInfo.InvariantCulture);
    private static readonly BackupShardTarget First = new("7", "cache-7", 6379, [new(0, 9), new(50, 99)], "peer.example");
    private static readonly BackupShardTarget Second = new("2", "cache-2", 6379, [new(10, 49), new(100, 16383)]);
    private static readonly BackupShardTarget SingleShard = First with { Slots = [new(0, 16383)] };
    private static readonly string[] S3Args = [S3BucketFlag, "bucket", S3EndpointFlag, "https://storage.example",
        S3RegionFlag, "region", S3PrefixFlag, Prefix, S3ForcePathStyleFlag, "true", S3CredentialsFileFlag, "/etc/valkey-s3"];

    private static ValkeyS3DestinationSpec S3() => new()
    {
        Bucket = "bucket",
        Region = "region",
        Prefix = "unisolated",
        Endpoint = "https://storage.example",
        ForcePathStyle = true,
        CredentialsSecretName = "object-store"
    };

    private static ValkeyBackup Backup() => new()
    {
        Metadata = new() { Name = "daily", NamespaceProperty = "ns", Uid = "backup-uid" },
        Spec = new() { TargetRef = new() { Name = "cache" }, Destination = new() { S3 = S3() } }
    };

    private static void AssertS3(V1PodSpec pod, V1Container container)
    {
        var mount = container.VolumeMounts.Single(m => m.MountPath == "/etc/valkey-s3");
        Assert.True(mount.ReadOnlyProperty);
        var projection = pod.Volumes.Single(v => v.Name == mount.Name).Projected;
        Assert.Equal(288, projection.DefaultMode);
        var secrets = projection.Sources.Select(s => s.Secret).ToList();
        Assert.All(secrets, s => Assert.Equal("object-store", s.Name));
        Assert.NotEqual(true, secrets[0].Optional);
        Assert.True(secrets[1].Optional);
        Assert.Equal([S3AccessKeyIdSecretKey, S3SecretAccessKeySecretKey, S3SessionTokenSecretKey],
            secrets.SelectMany(s => s.Items).Select(i => i.Key));
        Assert.All(secrets.SelectMany(s => s.Items), i => Assert.Equal(i.Key, i.Path));
    }

    [Fact]
    public void SequentialJobSeparatesCredentialsAndUsesContractArguments()
    {
        var target = Target();
        var backup = Backup();
        var request = BackupJobBuilder.Build(target, backup, [First, Second], "9.2.2", Prefix, ttlSecondsAfterFinished: 3600);
        var job = KubeJsonSerializer.Deserialize<V1Job>(KubeJsonSerializer.Serialize(request))!;
        var owner = Assert.Single(job.Metadata.OwnerReferences);
        Assert.True(owner.Controller);
        Assert.Equal(backup.Kind, owner.Kind);
        Assert.Equal(backup.Metadata.Uid, owner.Uid);
        Assert.Equal(backup.Metadata.Name, owner.Name);
        Assert.Equal("daily", job.Metadata.Labels[WorkloadLabels.Backup]);
        Assert.Equal("backup-uid", job.Metadata.Labels[WorkloadLabels.BackupUid]);
        Assert.Equal(target.Uid, job.Metadata.Labels[WorkloadLabels.TargetUid]);
        var podLabels = job.Spec.Template.Metadata.Labels;
        Assert.Equal("backup", podLabels[WorkloadLabels.Component]);
        Assert.Equal("daily", podLabels[WorkloadLabels.Backup]);
        Assert.Equal("backup-uid", podLabels[WorkloadLabels.BackupUid]);
        Assert.DoesNotContain(WorkloadLabels.TargetUid, podLabels.Keys);
        target.Metrics.Enabled = true;
        Assert.DoesNotContain(ServiceBuilder.Build(target), service =>
            service.Spec!.Selector!.All(pair => podLabels.TryGetValue(pair.Key, out var value) && value == pair.Value));
        Assert.Equal(0, job.Spec.BackoffLimit);
        Assert.Equal(3600, job.Spec.TtlSecondsAfterFinished);
        var pod = job.Spec.Template.Spec;
        Assert.False(pod.AutomountServiceAccountToken);
        Assert.Equal("Never", pod.RestartPolicy);
        Assert.True(pod.SecurityContext.RunAsNonRoot);
        Assert.Equal(999, pod.SecurityContext.RunAsUser);
        Assert.Equal(999, pod.SecurityContext.RunAsGroup);
        Assert.Equal(999, pod.SecurityContext.FsGroup);
        Assert.Equal("RuntimeDefault", pod.SecurityContext.SeccompProfile.Type);
        Assert.Equal("20Gi", pod.Volumes.Single(v => v.Name == "spool").EmptyDir.SizeLimit.ToString());
        Assert.Equal([$"{SubcommandCapture}-7", $"{SubcommandCapture}-2", "verify-rdb"], pod.InitContainers.Select(c => c.Name));
        var upload = Assert.Single(pod.Containers);
        foreach (var container in pod.InitContainers.Append(upload))
        {
            Assert.False(container.SecurityContext.AllowPrivilegeEscalation);
            Assert.True(container.SecurityContext.ReadOnlyRootFilesystem);
            Assert.Equal("ALL", Assert.Single(container.SecurityContext.Capabilities.Drop));
            var tmp = container.VolumeMounts.Single(m => m.MountPath == "/tmp");
            Assert.NotNull(pod.Volumes.Single(v => v.Name == tmp.Name).EmptyDir);
            if (container.Name == "verify-rdb") continue;
            Assert.Equal("/" + BinaryName, Assert.Single(container.Command));
            Assert.Equal(BackupJobBuilder.DefaultToolImage, container.Image);
        }
        foreach (var capture in pod.InitContainers.Take(2))
        {
            Assert.Equal(["spool", "capture-tmp", "auth", "tls"], capture.VolumeMounts.Select(m => m.Name));
            Assert.NotEqual(true, capture.VolumeMounts.Single(m => m.MountPath == "/spool").ReadOnlyProperty);
            Assert.True(capture.VolumeMounts.Single(m => m.MountPath == "/etc/valkey-backup-auth").ReadOnlyProperty);
            Assert.True(capture.VolumeMounts.Single(m => m.MountPath == "/etc/valkey-tls").ReadOnlyProperty);
        }
        var auth = pod.Volumes.Single(v => v.Name == "auth").Secret;
        Assert.Equal(target.Names.Acl, auth.SecretName);
        var item = Assert.Single(auth.Items);
        Assert.Equal(InternalUsers.Backup, item.Key);
        Assert.Equal(InternalUsers.Backup, item.Path);
        Assert.Equal(288, item.Mode);
        var tls = pod.Volumes.Single(v => v.Name == "tls").Secret;
        Assert.Equal(target.TlsSecret, tls.SecretName);
        Assert.Equal(288, tls.DefaultMode);
        Assert.Equal(["ca.crt", "tls.crt", "tls.key"], tls.Items.Select(i => i.Key));
        Assert.Equal([SubcommandCapture, VersionFlag, Version, EndpointFlag, "cache-7:6379",
            UsernameFlag, InternalUsers.Backup, PasswordFileFlag, "/etc/valkey-backup-auth/" + InternalUsers.Backup,
            ValkeyVersionFlag, "9.2.2", MaxBytesFlag, "21474836480", ShardIdFlag, "7",
            SlotsFlag, "0-9,50-99", RdbPathFlag, "/spool/7.rdb", ManifestPathFlag, Manifest,
            BackupUidFlag, "backup-uid", TargetUidFlag, target.Uid, SourceTopologyFlag, ClusterTopology,
            ExpectedShardCountFlag, "2", TlsCaFlag, "/etc/valkey-tls/ca.crt",
            TlsServerNameFlag, "peer.example", TlsCertFlag, "/etc/valkey-tls/tls.crt", TlsKeyFlag, "/etc/valkey-tls/tls.key"],
            pod.InitContainers[0].Args);
        Assert.Contains("10-49,100-16383", pod.InitContainers[1].Args);
        Assert.Contains("cache-2", pod.InitContainers[1].Args);

        var verify = pod.InitContainers.Last();
        Assert.Equal(target.Cluster!.Pod.Image, verify.Image);
        Assert.Equal("/bin/sh", Assert.Single(verify.Command));
        Assert.Equal(["-eu", "-c", """for f in "$@"; do valkey-check-rdb "$f"; done""", "sh",
            "/spool/7.rdb", "/spool/2.rdb"], verify.Args);
        Assert.Equal(["spool", "verify-tmp"], verify.VolumeMounts.Select(m => m.Name));
        Assert.True(verify.VolumeMounts.Single(m => m.MountPath == "/spool").ReadOnlyProperty);

        Assert.Equal(SubcommandUpload, upload.Name);
        Assert.Equal([SubcommandUpload, VersionFlag, Version, ManifestPathFlag, Manifest, .. S3Args,
            ResultPathFlag, "/dev/termination-log"], upload.Args);
        Assert.Equal("/dev/termination-log", upload.TerminationMessagePath);
        Assert.Equal("File", upload.TerminationMessagePolicy);
        Assert.Equal(["spool", "upload-tmp", "s3"], upload.VolumeMounts.Select(m => m.Name));
        Assert.True(upload.VolumeMounts.Single(m => m.MountPath == "/spool").ReadOnlyProperty);
        AssertS3(pod, upload);
    }

    [Fact]
    public void SentinelCaptureDeclaresOneShardWithoutSlots()
    {
        var target = Target(false);
        var backup = Backup();
        backup.Spec!.TargetRef.Kind = ValkeyTargetKinds.ValkeySentinel;
        var job = BackupJobBuilder.Build(target, backup, [Second with { Slots = [] }], "9.2.2", Prefix);
        var args = job.Spec!.Template!.Spec!.InitContainers![0].Args!;
        Assert.Equal(SentinelTopology, args[args.IndexOf(SourceTopologyFlag) + 1]);
        Assert.Equal("1", args[args.IndexOf(ExpectedShardCountFlag) + 1]);
        Assert.DoesNotContain(SlotsFlag, args);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EphemeralClaimHonorsMaxBytesAndOptionalCredentials(bool tls)
    {
        var target = Target();
        target.Tls.Enabled = tls;
        target.Tls.RequireClientAuth = false;
        var backup = Backup();
        backup.Spec!.Destination.S3 = new() { Bucket = "bucket" };
        backup.Spec.Destination.Spool = new() { StorageType = "EphemeralPvc", StorageClassName = "fast", SizeLimit = "10G", MaxBytes = 1234567 };
        var job = BackupJobBuilder.Build(target, backup, [SingleShard], "9.2.2", Prefix, "custom:1");
        var pod = job.Spec!.Template!.Spec!;
        var claim = pod.Volumes!.Single(v => v.Name == "spool").Ephemeral!.VolumeClaimTemplate!.Spec!;
        Assert.Equal("fast", claim.StorageClassName);
        Assert.Equal(ValkeyAccessModes.ReadWriteOncePod, Assert.Single(claim.AccessModes!));
        Assert.Equal("10G", claim.Resources!.Requests!["storage"].ToString());
        var capture = pod.InitContainers![0];
        Assert.Equal("custom:1", capture.Image);
        Assert.Equal("1234567", capture.Args![capture.Args.IndexOf(MaxBytesFlag) + 1]);
        Assert.DoesNotContain(TlsCertFlag, capture.Args);
        Assert.DoesNotContain(TlsKeyFlag, capture.Args);
        Assert.Equal(tls, capture.Args.Contains(TlsCaFlag));
        Assert.Equal(tls, pod.Volumes!.Any(v => v.Name == "tls"));
        if (tls) Assert.Equal("ca.crt", Assert.Single(pod.Volumes!.Single(v => v.Name == "tls").Secret!.Items!).Key);
        Assert.DoesNotContain(pod.Volumes!, v => v.Name == "s3");
        Assert.Equal([SubcommandUpload, VersionFlag, Version, ManifestPathFlag, Manifest, S3BucketFlag, "bucket",
            S3RegionFlag, "us-east-1", S3PrefixFlag, Prefix, S3ForcePathStyleFlag, "false", ResultPathFlag, "/dev/termination-log"],
            Assert.Single(pod.Containers!).Args);
    }

    [Theory]
    [InlineData("20Gi", 20L << 30)]
    [InlineData("500Mi", 500L << 20)]
    [InlineData("1Ki", 1024)]
    [InlineData("1Ti", 1L << 40)]
    [InlineData("1Pi", 1L << 50)]
    [InlineData("1Ei", 1L << 60)]
    [InlineData("10G", 10_000_000_000L)]
    [InlineData("1K", 1000)]
    [InlineData("1M", 1_000_000)]
    [InlineData("1T", 1_000_000_000_000L)]
    [InlineData("1P", 1_000_000_000_000_000L)]
    [InlineData("1E", 1_000_000_000_000_000_000L)]
    [InlineData("9007199254740993", 9007199254740993L)]
    public void ByteQuantitiesAreExact(string quantity, long expected)
    {
        var backup = Backup();
        backup.Spec!.Destination.Spool = new() { SizeLimit = quantity };
        var request = BackupJobBuilder.Build(Target(), backup, [SingleShard], "9.2.2", Prefix);
        var pod = KubeJsonSerializer.Deserialize<V1Job>(KubeJsonSerializer.Serialize(request))!.Spec.Template.Spec;
        var args = pod.InitContainers[0].Args;
        Assert.Equal(expected.ToString(CultureInfo.InvariantCulture), args[args.IndexOf(MaxBytesFlag) + 1]);
        Assert.Equal((decimal)expected, pod.Volumes.Single(v => v.Name == "spool").EmptyDir.SizeLimit.ToDecimal());
    }

    [Fact]
    public void UnsafeOrAmbiguousInputFailsClosed()
    {
        var target = Target();
        var backup = Backup();
        void Build(params BackupShardTarget[] shards) => BackupJobBuilder.Build(target, backup, shards, "9.2.2", Prefix);
        Assert.Throws<OverflowException>(() => BackupJobBuilder.ParseKubernetesQuantityBytes("8Ei"));
        Assert.Throws<FormatException>(() => BackupJobBuilder.ParseKubernetesQuantityBytes("3GiB"));
        Assert.Throws<ArgumentException>(() => Build());
        Assert.Throws<ArgumentException>(() => Build(First));
        Assert.Throws<ArgumentException>(() => Build(First, Second with { ShardId = First.ShardId }));
        Assert.Throws<ArgumentException>(() => Build(SingleShard with { ShardId = "../foo" }));
        Assert.Throws<ArgumentException>(() => Build(SingleShard with { ShardId = "" }));
        backup.Spec!.Destination.S3!.CredentialsSecretName = target.Names.Acl;
        Assert.Throws<ArgumentException>(() => Build(SingleShard));
        backup.Spec.Destination.S3 = S3();
        backup.Status = new() { TargetUid = "stale" };
        Assert.Throws<ArgumentException>(() => Build(SingleShard));
    }

    [Fact]
    public void LongNamesKeepUidAndMemberIsolation()
    {
        var backup = Backup();
        var name = backup.Metadata.Name = "long." + new string('a', 248);
        var job = BackupJobBuilder.Build(Target(), backup, [SingleShard], "9.2.2", Prefix);
        Assert.Equal(WorkloadNaming.BackupJob(name, backup.Metadata.Uid), job.Name);
        Assert.Matches("^[a-z0-9-]{1,63}$", job.Name);
        Assert.NotEqual(job.Name, WorkloadNaming.BackupJob(name, "other-uid"));
        Assert.InRange(job.Metadata!.Labels![WorkloadLabels.Backup].Length, 1, 63);
        var snapshot = WorkloadNaming.VolumeSnapshot(name, "uid", "1", "data");
        Assert.Matches("^[a-z0-9-]{1,63}$", snapshot);
        Assert.NotEqual(snapshot, WorkloadNaming.VolumeSnapshot(name, "uid", "1", "replica"));
        Assert.NotEqual(snapshot, WorkloadNaming.VolumeSnapshot(name, "uid", "2", "data"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RestoreOnlyRunsOnNewPodsWithDisjointVolumes(bool ephemeral)
    {
        var client = new FakeClientBuilder().WithScheme(Scheme.CreateDefault()).Build();
        var target = Target();
        var member = new WorkloadMember(MemberRole.Primary, 0, 1, 0);
        var creds = InternalCredentialBundle.Generate();
        var config = ValkeyConfigRenderer.RenderCluster(target.Cluster!, member.Tier, creds);
        var hash = new string('a', 64);
        var options = new ColdRestorePodOptions("7", S3(), Prefix, ephemeral, hash,
            ephemeral ? new() { StorageType = "EphemeralPvc", SizeLimit = "500Mi" } : null, "tool:test");
        var spec = PodBuilder.Build(target, member, config, options).Spec!;
        var init = Assert.Single(spec.InitContainers!);
        Assert.Equal(SubcommandRestore, init.Name);
        Assert.Equal("/" + BinaryName, Assert.Single(init.Command!));
        Assert.Equal("tool:test", init.Image);
        Assert.Equal([SubcommandRestore, VersionFlag, Version, ShardIdFlag, "7", .. S3Args,
            ExpectedManifestSha256Flag, hash, RdbPathFlag, "/restore-spool/restore.rdb", DataDirectoryFlag, "/data",
            AppendOnlyFlag, ephemeral ? "true" : "false"], init.Args);
        Assert.True(init.SecurityContext!.ReadOnlyRootFilesystem);
        Assert.False(init.SecurityContext.AllowPrivilegeEscalation);
        Assert.Equal("ALL", Assert.Single(init.SecurityContext.Capabilities!.Drop!));

        var projector = new WorkloadProjector(client, target);
        var key = new NamespacedName(target.Namespace, target.Names.Pod(member));
        await projector.ApplyMemberAsync(member, creds, default, options);
        var pod = await client.GetAsync<V1Pod>(key);
        var restore = Assert.Single(pod.Spec.InitContainers);
        Assert.Equal(init.Args!, restore.Args);
        Assert.Equal(["/data", "/restore-spool", "/tmp", "/etc/valkey-s3"], restore.VolumeMounts.Select(m => m.MountPath));
        V1Volume Mounted(string path) => pod.Spec.Volumes.Single(v => v.Name == restore.VolumeMounts.Single(m => m.MountPath == path).Name);
        Assert.Equal(target.Names.Pvc(member), Mounted("/data").PersistentVolumeClaim.ClaimName);
        Assert.NotNull(Mounted("/tmp").EmptyDir);
        var spool = Mounted("/restore-spool");
        Assert.Null(spool.PersistentVolumeClaim);
        if (ephemeral)
        {
            var claim = spool.Ephemeral.VolumeClaimTemplate.Spec;
            Assert.Equal(ValkeyAccessModes.ReadWriteOncePod, Assert.Single(claim.AccessModes));
            Assert.Equal("500Mi", claim.Resources.Requests["storage"].ToString());
        }
        else Assert.Equal("20Gi", spool.EmptyDir.SizeLimit.ToString());
        AssertS3(pod.Spec, restore);
        var server = Assert.Single(pod.Spec.Containers);
        Assert.Equal(["/bin/sh", "/etc/valkey/guard.sh"], server.Command);
        Assert.DoesNotContain(server.VolumeMounts, m => m.Name is "s3" or "restore-spool");

        await projector.ApplyMemberAsync(member, creds, default);
        Assert.Equal(pod.Metadata.ResourceVersion, (await client.GetAsync<V1Pod>(key)).Metadata.ResourceVersion);
        var other = member with { MemberId = 1 };
        var otherKey = new NamespacedName(target.Namespace, target.Names.Pod(other));
        await projector.ApplyMemberAsync(other, creds, default);
        await projector.ApplyMemberAsync(other, creds, default, options);
        Assert.Null((await client.GetAsync<V1Pod>(otherKey)).Spec.InitContainers);
    }

    [Fact]
    public void RestoreOmitsUnconfiguredInputs()
    {
        var target = Target(false);
        var member = new WorkloadMember(MemberRole.Primary, 0, 0);
        var config = ValkeyConfigRenderer.RenderSentinelData(target.Sentinel!, member.Tier, InternalCredentialBundle.Generate());
        var restore = new ColdRestorePodOptions("data", new() { Bucket = "bucket" }, Prefix, false);
        var spec = PodBuilder.Build(target, member, config, restore).Spec!;
        Assert.DoesNotContain(spec.Volumes!, v => v.Name == "s3");
        var args = Assert.Single(spec.InitContainers!).Args!;
        Assert.DoesNotContain(S3CredentialsFileFlag, args);
        Assert.DoesNotContain(S3EndpointFlag, args);
        Assert.DoesNotContain(ExpectedManifestSha256Flag, args);
        Assert.Throws<ArgumentException>(() => PodBuilder.Build(target, member with { Role = MemberRole.Sentinel }, config, restore));
    }

    private sealed class Mapper(bool installed) : IRestMapper
    {
        public ValueTask<RestMapping?> TryMapAsync(GroupVersionKind gvk, CancellationToken cancellationToken = default)
        {
            Assert.Equal(new GroupVersionKind("snapshot.storage.k8s.io", "v1", "VolumeSnapshot"), gvk);
            return ValueTask.FromResult<RestMapping?>(installed
                ? new(gvk, new(gvk.Group, gvk.Version, "volumesnapshots"), ResourceScope.Namespaced) : null);
        }

        public ValueTask<RestMapping?> TryMapAsync(GroupVersionResource gvr, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public void Reset() { }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SnapshotDiscoveryOwnershipAndRetention(bool delete)
    {
        var client = new FakeClientBuilder().WithScheme(Scheme.CreateDefault()).Build();
        var target = Target();
        var backup = Backup();
        backup.Spec!.Method = ValkeyBackupMethods.VolumeSnapshot;
        backup.Spec.Destination = new() { VolumeSnapshot = new() { VolumeSnapshotClassName = delete ? "fast" : null } };
        if (delete) backup.Spec.ArtifactRetentionPolicy = ValkeyRetentionPolicies.Delete;

        var gvk = VolumeSnapshotProjector.VolumeSnapshot;
        Task<EcosystemProjectionStatus> Project(IRestMapper? mapper) =>
            new VolumeSnapshotProjector(client, mapper).ProjectVolumeSnapshotAsync(target, backup, "7", "source", default);
        Assert.Equal(EcosystemProjectionStatus.CrdNotInstalled, await Project(null));
        Assert.Equal(EcosystemProjectionStatus.CrdNotInstalled, await Project(new Mapper(false)));
        Assert.Empty(await client.ListAsync(gvk));
        Assert.Equal(EcosystemProjectionStatus.Applied, await Project(new Mapper(true)));
        var snapshot = Assert.Single(await client.ListAsync(gvk));
        Assert.Equal(WorkloadNaming.VolumeSnapshot("daily", "backup-uid", "7", "source"), snapshot.Name);
        Assert.Equal(target.Namespace, snapshot.Namespace);
        Assert.Contains(snapshot.Metadata.ManagedFields, field => field.Manager == FieldManagers.BackupController);
        var labels = snapshot.Metadata.Labels;
        Assert.Equal("daily", labels[WorkloadLabels.Backup]);
        Assert.Equal("backup-uid", labels[WorkloadLabels.BackupUid]);
        Assert.Equal(target.Names.Kind, labels[WorkloadLabels.Kind]);
        Assert.Equal(target.Names.Name, labels[WorkloadLabels.Target]);
        Assert.Equal(target.Uid, labels[WorkloadLabels.TargetUid]);
        Assert.Equal("7", labels[WorkloadLabels.ShardId]);
        var spec = snapshot.Content["spec"]!;
        Assert.Equal("source", spec["source"]!["persistentVolumeClaimName"]!.GetValue<string>());
        if (delete)
        {
            var owner = Assert.Single(snapshot.Metadata.OwnerReferences);
            Assert.True(owner.Controller);
            Assert.Equal(backup.Kind, owner.Kind);
            Assert.Equal(backup.Metadata.Uid, owner.Uid);
            Assert.Equal("fast", spec["volumeSnapshotClassName"]!.GetValue<string>());
        }
        else
        {
            Assert.Null(snapshot.Content["metadata"]!["ownerReferences"]);
            Assert.Null(spec["volumeSnapshotClassName"]);
        }
        Assert.Equal(EcosystemProjectionStatus.Applied, await Project(new Mapper(true)));
        Assert.Equal(snapshot.ResourceVersion, Assert.Single(await client.ListAsync(gvk)).ResourceVersion);
        var projector = new VolumeSnapshotProjector(client, new Mapper(true));
        Assert.Equal(EcosystemProjectionStatus.ForeignOwner,
            await projector.ProjectVolumeSnapshotAsync(Target(uid: "recreated"), backup, "7", "source", default));
    }

    [Fact]
    public void SnapshotStatusDistinguishesUnknownFalseAndReady()
    {
        var snapshot = new UnstructuredObject { GroupVersionKind = VolumeSnapshotProjector.VolumeSnapshot };
        Assert.Equal(new VolumeSnapshotObservation(null, null, null), VolumeSnapshotProjector.InspectVolumeSnapshot(snapshot));
        snapshot.Content["status"] = JsonNode.Parse("""{"readyToUse":false,"error":{"message":"unavailable"}}""");
        Assert.Equal(new VolumeSnapshotObservation(false, null, "unavailable"), VolumeSnapshotProjector.InspectVolumeSnapshot(snapshot));
        snapshot.Content["status"] = JsonNode.Parse("""{"readyToUse":true,"restoreSize":"20Gi"}""");
        Assert.Equal(new VolumeSnapshotObservation(true, "20Gi", null), VolumeSnapshotProjector.InspectVolumeSnapshot(snapshot));
    }
}
