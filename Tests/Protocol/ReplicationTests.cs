using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Xunit;
using static ValkeyCube.Protocol.Tests.Loopback;

namespace ValkeyCube.Protocol.Tests;

public sealed class ReplicationTests : IDisposable
{
    private const string Marker = "0123456789abcdef0123456789abcdef01234567";
    private const string Sync = "\n\n+FULLRESYNC " + Marker + " 123\r\n";
    private const string Header = Sync + "$EOF:" + Marker + "\r\n";
    private readonly string dir = Directory.CreateDirectory(Guid.NewGuid().ToString("N")).FullName;
    private string Destination => Path.Combine(dir, "dump.rdb");
    public void Dispose() => Directory.Delete(dir, true);

    private static byte[] Snapshot()
    {
        byte[] bytes = [.. "VALKEY081"u8, .. new byte[65500], .. Encoding.ASCII.GetBytes(Marker + Marker), 0xff, .. new byte[8]];
        FixCrc(bytes);
        return bytes;
    }

    private static void FixCrc(byte[] bytes) =>
        BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(^8), RdbCrc64.Compute(bytes.AsSpan(..^8)));

    [Fact]
    public void JonesVector() => Assert.Equal(0xe9c6d914c4b8d9caUL, RdbCrc64.Compute("123456789"u8));

    [Theory]
    [InlineData("zero")]
    [InlineData("magic")]
    [InlineData("eof")]
    [InlineData("flip")]
    [InlineData("junk")]
    [InlineData("short")]
    public async Task RejectInvalidEnvelopeEvenWithRepairedChecksum(string kind)
    {
        var data = Snapshot();
        switch (kind)
        {
            case "zero": data.AsSpan(^8).Clear(); break;
            case "magic": data[8] = (byte)'0'; FixCrc(data); break;
            case "eof": data[^9] = 0; FixCrc(data); break;
            case "flip": data[100] ^= 1; break;
            case "junk": data = [.. data, 0x42]; break;
            case "short": data = data[..^1]; break;
        }
        using var stream = new MemoryStream(data);
        await Assert.ThrowsAsync<InvalidDataException>(() => RdbValidator.ValidateAsync(stream, data.Length));
    }

    private static ReplicationTransferOptions Options(long limit) =>
        new(limit, TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(5))
        {
            Credentials = new("user", "password"),
            MaxKeepalives = 2
        };

    private static async Task Handshake(Stream s)
    {
        foreach (string[] args in new string[][]
        {
            ["AUTH", "user", "password"], ["REPLCONF", "version", "9.2.0"],
            ["REPLCONF", "capa", "eof"], ["REPLCONF", "rdb-only", "1"]
        })
        {
            await Expect(s, args);
            await Send(s, "+OK\r\n");
        }
        await Expect(s, "PSYNC", "?", "-1");
    }

    [Fact]
    public async Task KeepsEmbeddedMarkersAndWaitsForClose()
    {
        using var server = new Loopback();
        var bytes = Snapshot();
        var peer = server.Respond(async s =>
        {
            await Handshake(s);
            await Send(s, Header);
            await s.WriteAsync(bytes.AsMemory(..^9));
            await Task.Delay(20);
            await s.WriteAsync(bytes.AsMemory(^9));
            foreach (char c in Marker) await Send(s, c.ToString());
        });
        var transfer = new ReplicationTransferClient(server.Options, Options(bytes.Length));
        var result = await transfer.CaptureAsync(Destination);
        Assert.Equal(123, result.Offset);
        Assert.Equal(new RdbDigest(bytes.Length, Convert.ToHexStringLower(SHA256.HashData(bytes))), result.Digest);
        Assert.Equal(bytes, await File.ReadAllBytesAsync(Destination));
        await peer;
    }

    [Theory]
    [InlineData("limit")]
    [InlineData("idle")]
    [InlineData("total")]
    [InlineData("marker")]
    [InlineData("trailing")]
    public async Task FailuresDeleteTemporaryFile(string kind)
    {
        using var server = new Loopback();
        var bytes = Snapshot();
        var peer = server.Respond(async s =>
        {
            await Handshake(s);
            await Send(s, Header);
            await s.WriteAsync(bytes);
            await Send(s, kind == "marker" ? new string('a', 40) : Marker);
            if (kind == "trailing") await Send(s, "junk");
            if (kind is "limit" or "idle" or "total") Assert.Equal(0, await s.ReadAsync(new byte[1]));
        });
        var options = Options(kind == "limit" ? bytes.Length - 1 : bytes.Length + 20);
        if (kind == "idle") options = options with { IdleTimeout = TimeSpan.FromMilliseconds(300) };
        if (kind == "total") options = options with { TotalTimeout = TimeSpan.FromMilliseconds(300) };
        var transfer = new ReplicationTransferClient(server.Options, options);
        if (kind is "idle" or "total") await Assert.ThrowsAnyAsync<OperationCanceledException>(() => transfer.CaptureAsync(Destination));
        else await Assert.ThrowsAsync<InvalidDataException>(() => transfer.CaptureAsync(Destination));
        Assert.Empty(Directory.EnumerateFileSystemEntries(dir));
        await peer;
    }

    [Theory]
    [InlineData(Sync + "$100\r\n")]
    [InlineData(Sync + "$EOF:abc\r\n")]
    [InlineData("\n" + Header)]
    [InlineData("+CONTINUE\r\n")]
    public async Task RejectInvalidHandshake(string header)
    {
        using var server = new Loopback();
        var peer = server.Respond(async s =>
        {
            await Handshake(s);
            await Send(s, header);
        });
        var transfer = new ReplicationTransferClient(server.Options, Options(1024));
        await Assert.ThrowsAsync<Resp3ProtocolException>(() => transfer.CaptureAsync(Destination));
        Assert.Empty(Directory.EnumerateFileSystemEntries(dir));
        await peer;
    }

    [Fact]
    public async Task MissingAckStopsBeforeNextCommand()
    {
        using var server = new Loopback();
        var peer = server.Respond(async s =>
        {
            await Expect(s, "AUTH", "user", "password");
            await Send(s, "+OK\r\n");
            await Expect(s, "REPLCONF", "version", "9.2.0");
            Assert.Equal(0, await s.ReadAsync(new byte[1]));
        });
        var transfer = new ReplicationTransferClient(server.Options, Options(1024) with { IdleTimeout = TimeSpan.FromMilliseconds(300) });
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => transfer.CaptureAsync(Destination));
        await peer;
    }

    [Fact]
    public async Task RejectOlderVersionBeforeConnect()
    {
        using var server = new Loopback();
        var transfer = new ReplicationTransferClient(server.Options, Options(1024) with { ValkeyVersion = "9.1.9" });
        await Assert.ThrowsAsync<ArgumentException>(() => transfer.CaptureAsync(Destination));
        Assert.False(server.Pending);
    }
}
