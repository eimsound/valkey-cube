using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text.Json;
using ValkeyCube.Protocol;
using ValkeyCube.Tool;
using Xunit;
using static ValkeyCube.Protocol.ValkeyToolContract;

namespace ValkeyCube.Storage.Tests;

public sealed class RestoreObjectTests : IDisposable
{
    private const string Manifest = "/bucket/backup/" + BackupManifestFileName;
    private const string Shard = "/bucket/backup/0.rdb";
    private readonly string dir = Directory.CreateTempSubdirectory().FullName;
    private string Data => Path.Combine(dir, "data");
    private string Spool => Path.Combine(dir, "spool");
    public void Dispose() => Directory.Delete(dir, true);

    private static byte[] SeedManifest(S3Stub server)
    {
        byte[] rdb = [.. "VALKEY081"u8, 0xff, .. new byte[8]];
        BinaryPrimitives.WriteUInt64LittleEndian(rdb.AsSpan(^8), RdbCrc64.Compute(rdb.AsSpan(..^8)));
        var shard = new ShardBackupArtifact("0", "0.rdb", rdb.Length, Convert.ToHexStringLower(SHA256.HashData(rdb)),
            new string('a', 40), 0, []);
        server.Objects[Manifest] = JsonSerializer.SerializeToUtf8Bytes(
            new(ContractVersion, "backup", "target", DateTimeOffset.UtcNow, SentinelTopology, 1, [shard]), ProtocolJsonContext.Default.BackupManifest);
        return rdb;
    }

    private async Task<string> Restore(string endpoint, ValkeyToolExitCode expected, CancellationToken ct = default)
    {
        string credentials = Path.Combine(dir, "credentials");
        File.WriteAllText(credentials, "accessKeyId=access\nsecretAccessKey=secret\nsessionToken=session==\n");
        using var stderr = new StringWriter();
        var exit = await ValkeyToolCli.RunAsync([SubcommandRestore, VersionFlag, ContractVersion.ToString(),
            S3EndpointFlag, endpoint, S3BucketFlag, "bucket", S3PrefixFlag, "backup", S3ForcePathStyleFlag, "true",
            S3CredentialsFileFlag, credentials, ShardIdFlag, "0", RdbPathFlag, Path.Combine(Spool, "restore.rdb"),
            DataDirectoryFlag, Data, AppendOnlyFlag, "false"], TextWriter.Null, stderr, ct);
        Assert.True(exit == (int)expected, $"Exit {exit}: {stderr}");
        Assert.False(Directory.Exists(Spool) && Directory.EnumerateFileSystemEntries(Spool).Any());
        if (expected != ValkeyToolExitCode.Success) Assert.False(Directory.Exists(Data));
        return stderr.ToString();
    }

    [Theory]
    [InlineData(404, "Unknown")]
    [InlineData(400, "NoSuchKey")]
    [InlineData(400, "NotFound")]
    public async Task MissingShardFailsOnFirstReadWithKeyAndNoServerDetail(int status, string code)
    {
        await using var server = new S3Stub { GetError = key => key == Shard ? (status, code) : null };
        SeedManifest(server);
        var message = await Restore(server.Endpoint, ValkeyToolExitCode.RestoreObjectNotFound);
        Assert.Equal([Manifest, Shard], server.Reads);
        Assert.Contains("backup/0.rdb", message);
        Assert.Contains(status == 404 ? "404" : code, message);
        Assert.DoesNotContain("private detail", message);
    }

    [Fact]
    public async Task TransientShardReadCanRecover()
    {
        int attempts = 0;
        await using var server = new S3Stub { GetError = key => key == Shard && ++attempts == 1 ? (503, "SlowDown") : null };
        server.Objects[Shard] = SeedManifest(server);
        await Restore(server.Endpoint, ValkeyToolExitCode.Success);
        Assert.Equal([Manifest, Shard, Shard], server.Reads);
        Assert.Equal(server.Objects[Shard], File.ReadAllBytes(Path.Combine(Data, RdbFileName)));
    }

    [Fact]
    public async Task PersistentServerErrorExhaustsReadsAndRemainsStorage()
    {
        await using var server = new S3Stub { GetError = key => key == Shard ? (500, "InternalError") : null };
        SeedManifest(server);
        var message = await Restore(server.Endpoint, ValkeyToolExitCode.Storage);
        Assert.Equal([Manifest, Shard, Shard, Shard], server.Reads);
        Assert.Contains("500", message);
        Assert.Contains("backup/0.rdb", message);
    }

    [Fact]
    public async Task ConnectionRefusedExhaustsReadsAndRemainsStorage()
    {
        using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var message = await Restore($"http://{socket.LocalEndPoint}/", ValkeyToolExitCode.Storage);
        Assert.Contains("3 attempts", message);
        Assert.Contains(BackupManifestFileName, message);
    }

    [Fact]
    public async Task CancellationStopsFurtherReads()
    {
        using var stop = new CancellationTokenSource();
        await using var server = new S3Stub { GetError = _ => { stop.Cancel(); return (503, "SlowDown"); } };
        await Restore(server.Endpoint, ValkeyToolExitCode.Cancelled, stop.Token);
        Assert.Equal(Manifest, Assert.Single(server.Reads));
    }
}
