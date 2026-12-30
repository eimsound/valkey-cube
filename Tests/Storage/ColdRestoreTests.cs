using System.Buffers.Binary;
using System.Security.Cryptography;
using ValkeyCube.Protocol;
using Xunit;

namespace ValkeyCube.Storage.Tests;

public sealed class ColdRestoreTests : IDisposable
{
    private readonly string root = Directory.CreateDirectory(Guid.NewGuid().ToString("N")).FullName;
    private string Source => Path.Combine(root, "source.rdb");
    private string Data => Path.Combine(root, "data");
    private readonly RdbDigest digest;

    public ColdRestoreTests()
    {
        byte[] payload = [.. "VALKEY081"u8, 0xff, .. new byte[8]];
        BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(^8), RdbCrc64.Compute(payload.AsSpan(..^8)));
        File.WriteAllBytes(Source, payload);
        digest = new(payload.Length, Convert.ToHexStringLower(SHA256.HashData(payload)));
    }

    public void Dispose() => Directory.Delete(root, recursive: true);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PublishDurableLayoutOnce(bool aof)
    {
        await ColdRestoreStager.StageAsync(Source, Data, aof, digest);
        string rdb = Path.Combine(Data, "dump.rdb");
        if (aof)
        {
            Assert.False(File.Exists(rdb));
            string dir = Path.Combine(Data, "appendonlydir");
            rdb = Path.Combine(dir, "appendonly.aof.1.base.rdb");
            Assert.Equal("file appendonly.aof.1.base.rdb seq 1 type b\n",
                File.ReadAllText(Path.Combine(dir, "appendonly.aof.manifest")));
        }
        Assert.Equal(File.ReadAllBytes(Source), File.ReadAllBytes(rdb));
        Assert.Equal(digest.Sha256 + "\n", File.ReadAllText(Path.Combine(Data, ValkeyToolContract.RestoreMarkerFileName)));
        await Assert.ThrowsAsync<IOException>(() => ColdRestoreStager.StageAsync(Source, Data, !aof, digest));
    }

    [Theory]
    [InlineData("dump.rdb")]
    [InlineData("nodes.conf")]
    [InlineData("appendonlydir")]
    [InlineData(ValkeyToolContract.RestoreMarkerFileName)]
    [InlineData("foreign")]
    public async Task RejectExistingData(string name)
    {
        Directory.CreateDirectory(Data);
        var path = Path.Combine(Data, name);
        if (name == "appendonlydir") Directory.CreateDirectory(path);
        else File.WriteAllText(path, "original");
        await Assert.ThrowsAsync<IOException>(() => ColdRestoreStager.StageAsync(Source, Data, false, digest));
        Assert.Equal(path, Assert.Single(Directory.EnumerateFileSystemEntries(Data)));
        if (File.Exists(path)) Assert.Equal("original", File.ReadAllText(path));
    }

    [Fact]
    public async Task NeverPublishesCorruptRdb()
    {
        var bad = digest with { Sha256 = new string('0', 64) };
        await Assert.ThrowsAsync<InvalidDataException>(() => ColdRestoreStager.StageAsync(Source, Data, true, bad));
        File.WriteAllBytes(Source, new byte[digest.Length]);
        await Assert.ThrowsAsync<InvalidDataException>(() => ColdRestoreStager.StageAsync(Source, Data, false, digest));
        Assert.Empty(Directory.EnumerateFileSystemEntries(Data));
    }
}
