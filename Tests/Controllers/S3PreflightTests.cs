using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using Xunit;
using static ValkeyCube.Protocol.ValkeyToolContract;
using static ValkeyCube.Tests.Controllers.PeripheralFixture;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class S3PreflightTests
{
    private static V1Secret Credentials() => new()
    {
        Metadata = Meta("s3"),
        Data = new Dictionary<string, byte[]>
        {
            [S3AccessKeyIdSecretKey] = "access\n"u8.ToArray(),
            [S3SecretAccessKeySecretKey] = "secret\r\n"u8.ToArray()
        }
    };

    [Theory]
    [InlineData("users.acl")]
    [InlineData("sentinel-users.acl")]
    [InlineData("tls.key")]
    [InlineData("tls.crt")]
    [InlineData(S3AccessKeyIdSecretKey)]
    [InlineData(S3SecretAccessKeySecretKey)]
    public async Task InvalidCredentialsFailBeforeBarrierJobOrReadback(string key)
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        var backup = NewBackup();
        var s3 = backup.Spec!.Destination.S3!;
        s3.CredentialsSecretName = "s3";
        var secret = Credentials();
        secret.Data[key] = key == S3AccessKeyIdSecretKey ? [0xff] : "  "u8.ToArray();
        await f.Client.CreateAsync(secret);
        await f.Client.CreateAsync(backup);
        await f.Run(f.Backup, "backup", 3);
        var status = (await f.Read<ValkeyBackup>("backup")).Status!;
        Assert.Equal("Failed", status.Phase);
        Assert.Equal("InvalidS3Credentials", status.Conditions![0].Reason);
        Assert.Null(status.BackupId);
        Assert.Empty(await f.Client.ListAsync<V1Job>());
        Assert.NotEqual("BackupBarrier", (await f.F.Cluster()).Status!.Operation?.Kind);
        await Assert.ThrowsAsync<InvalidDataException>(() =>
            new LiveBackupArtifactStore(f.Client).DownloadManifestAsync("ns", s3, "prefix", null, default));
    }

    [Theory]
    [InlineData("users.acl", true)]
    [InlineData("tls.key", false)]
    public async Task RestoreRejectsMixedCredentialsBeforeBindingOrDownload(string key, bool external)
    {
        using var f = new PeripheralFixture(new()
        {
            Bootstrap = new() { RestoreName = "restore" },
            Tls = new() { Enabled = false }
        });
        var secret = Credentials();
        secret.Data[key] = "private"u8.ToArray();
        await f.Client.CreateAsync(secret);
        var backup = NewBackup();
        var s3 = backup.Spec.Destination.S3!;
        s3.CredentialsSecretName = "s3";
        string manifest = "daily/id/" + BackupManifestFileName;
        var restore = new ValkeyRestore { Metadata = Meta("restore"), Spec = new() { TargetRef = Target() } };
        if (external) restore.Spec.ExternalSource = new() { S3 = s3, ManifestKey = manifest };
        else
        {
            await f.Client.CreateAsync(backup);
            backup.Status = new() { Phase = "Succeeded", ManifestSha256 = Digest, ManifestPath = manifest };
            await f.Client.Status().UpdateAsync(backup);
            restore.Spec.BackupName = backup.Metadata.Name;
        }
        await f.Client.CreateAsync(restore);
        await f.Run(f.Restore, "restore", 2);
        var status = (await f.Read<ValkeyRestore>("restore")).Status!;
        Assert.Equal("Failed", status.Phase);
        Assert.Equal("InvalidS3Credentials", status.Conditions![0].Reason);
        Assert.Null(status.VerifiedManifestSha256);
        Assert.Null(f.Prefix);
        Assert.Empty(await f.Client.ListAsync<V1Pod>());
    }

    [Fact]
    public async Task MissingSecretWaitsAndValidSessionCredentialsAllowJob()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        var backup = NewBackup();
        var s3 = backup.Spec!.Destination.S3!;
        s3.CredentialsSecretName = "s3";
        s3.Endpoint = "https://store.example:9000/path";
        await f.Client.CreateAsync(backup);
        await f.Run(f.Backup, "backup", 2);
        Assert.Equal("AwaitingS3Credentials", (await f.Read<ValkeyBackup>("backup")).Status!.Conditions![0].Reason);
        var secret = Credentials();
        secret.Data[S3SessionTokenSecretKey] = "token"u8.ToArray();
        await f.Client.CreateAsync(secret);
        await f.Run(f.Backup, "backup", 2);
        Assert.Single(await f.Client.ListAsync<V1Job>());
    }

    [Theory]
    [InlineData("https://user:private@store.example")]
    [InlineData("http://@store.example")]
    [InlineData("https://store.example/path?key=private")]
    [InlineData("https://store.example/#private")]
    [InlineData("ftp://store.example")]
    [InlineData("store.example")]
    public async Task RejectEndpointAcrossBackupScheduleRestoreAndReadback(string endpoint)
    {
        using var f = new PeripheralFixture(new()
        {
            Bootstrap = new() { RestoreName = "restore" },
            Tls = new() { Enabled = false }
        });
        var backup = NewBackup();
        var destination = backup.Spec!.Destination;
        var s3 = destination.S3!;
        s3.Endpoint = endpoint;
        await f.Client.CreateAsync(new ValkeyScheduledBackup
        {
            Metadata = Meta("daily"),
            Spec = new() { TargetRef = Target(), Schedule = "* * * * *", Template = new() { Destination = destination } }
        });
        await f.Run(f.Schedule, "daily");
        var scheduled = (await f.Read<ValkeyScheduledBackup>("daily")).Status!;
        Assert.Contains(scheduled.Conditions!, c => c.Type == "Degraded" && c.Status == "True" && c.Reason == "InvalidS3Destination");
        Assert.Empty(await f.Client.ListAsync<ValkeyBackup>());
        await f.Client.CreateAsync(backup);
        await f.Run(f.Backup, "backup", 2);
        var status = (await f.Read<ValkeyBackup>("backup")).Status!;
        Assert.Equal("InvalidS3Destination", status.Conditions![0].Reason);
        Assert.Equal("Failed", status.Phase);
        Assert.Empty(await f.Client.ListAsync<V1Job>());
        await f.Client.CreateAsync(new ValkeyRestore
        {
            Metadata = Meta("restore"),
            Spec = new() { TargetRef = Target(), ExternalSource = new() { S3 = s3, ManifestKey = "daily/id/" + BackupManifestFileName } }
        });
        await f.Run(f.Restore, "restore", 3);
        var restore = (await f.Read<ValkeyRestore>("restore")).Status!;
        Assert.Equal("Failed", restore.Phase);
        Assert.Equal("InvalidManifestSource", restore.Conditions![0].Reason);
        Assert.Null(f.Prefix);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            new LiveBackupArtifactStore(f.Client).DeleteBackupPrefixAsync("ns", s3, "prefix", default));
    }
}
