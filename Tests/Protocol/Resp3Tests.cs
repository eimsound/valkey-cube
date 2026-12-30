using System.IO.Pipelines;
using System.Numerics;
using System.Text;
using Xunit;

namespace ValkeyCube.Protocol.Tests;

public sealed class Resp3Tests
{
    private const string Frame = "|1\r\n+ttl\r\n:42\r\n*3\r\n%1\r\n+k\r\n$4\r\ntext\r\n~2\r\n#t\r\n_\r\n=7\r\ntxt:abc\r\n";

    private static async Task<Resp3Value> Read(string wire, Resp3Limits? limits = null)
    {
        var pipe = PipeReader.Create(new MemoryStream(Encoding.UTF8.GetBytes(wire)));
        try { return await new Resp3Reader(pipe, limits).ReadAsync(); }
        finally { await pipe.CompleteAsync(); }
    }

    [Fact]
    public async Task EverySplitAndByteByByteWithBackpressurePreserveFollowingReply()
    {
        var bytes = Encoding.UTF8.GetBytes(Frame + "+NEXT\r\n");
        for (int split = 0; split <= bytes.Length; split++)
        {
            var pipe = new Pipe(new PipeOptions(pauseWriterThreshold: 2, resumeWriterThreshold: 1));
            var reader = new Resp3Reader(pipe.Reader);
            async Task Produce()
            {
                if (split == 0)
                {
                    foreach (var b in bytes) await pipe.Writer.WriteAsync(new byte[] { b });
                }
                else
                {
                    await pipe.Writer.WriteAsync(bytes.AsMemory(0, split));
                    await pipe.Writer.WriteAsync(bytes.AsMemory(split));
                }
                await pipe.Writer.CompleteAsync();
            }
            var producer = Produce();
            var result = Assert.IsType<Resp3Value.Attributed>(await reader.ReadAsync());
            Assert.Equal(new Resp3Value.Integer(42), Assert.Single(result.Attributes).Value);
            var array = Assert.IsType<Resp3Value.Array>(result.Value);
            var map = Assert.IsType<Resp3Value.Map>(array.Items[0]);
            Assert.Equal("text"u8.ToArray(), Assert.IsType<Resp3Value.BulkString>(Assert.Single(map.Pairs).Value).Payload.ToArray());
            var set = Assert.IsType<Resp3Value.Set>(array.Items[1]);
            Assert.Equal(new Resp3Value.Boolean(true), set.Items[0]);
            Assert.IsType<Resp3Value.Null>(set.Items[1]);
            var verbatim = Assert.IsType<Resp3Value.VerbatimString>(array.Items[2]);
            Assert.Equal("txt", verbatim.Format);
            Assert.Equal("abc"u8.ToArray(), verbatim.Payload.ToArray());
            Assert.Equal(new Resp3Value.SimpleString("NEXT"), await reader.ReadAsync());
            await pipe.Reader.CompleteAsync();
            await producer;
        }
    }

    [Fact]
    public async Task EveryTruncationFails()
    {
        for (int i = 0; i < Frame.Length; i++)
            await Assert.ThrowsAsync<Resp3ProtocolException>(() => Read(Frame[..i]));
    }

    [Fact]
    public async Task BinaryArgumentsRoundTrip()
    {
        using var stream = new MemoryStream();
        byte[] all = Enumerable.Range(0, 256).Select(x => (byte)x).ToArray();
        await Resp3Writer.WriteCommandAsync(stream, new ReadOnlyMemory<byte>[] { all, Array.Empty<byte>() });
        stream.Position = 0;
        var pipe = PipeReader.Create(stream);
        var a = Assert.IsType<Resp3Value.Array>(await new Resp3Reader(pipe).ReadAsync());
        Assert.Equal(all, Assert.IsType<Resp3Value.BulkString>(a.Items[0]).Payload.ToArray());
        Assert.Empty(Assert.IsType<Resp3Value.BulkString>(a.Items[1]).Payload.ToArray());
        await pipe.CompleteAsync();
    }

    [Fact]
    public async Task ScalarTypesAreDistinct()
    {
        Assert.Equal(new Resp3Value.Double(-1.25), await Read(",-1.25\r\n"));
        Assert.Equal(new Resp3Value.Double(double.PositiveInfinity), await Read(",inf\r\n"));
        Assert.Equal(new Resp3Value.BigNumber(BigInteger.One << 64), await Read("(18446744073709551616\r\n"));
        Assert.IsType<Resp3Value.BlobError>(await Read("!3\r\nERR\r\n"));
        Assert.IsType<Resp3Value.SimpleError>(await Read("-ERR\r\n"));
        Assert.IsType<Resp3Value.Push>(await Read(">1\r\n+event\r\n"));
    }

    [Theory]
    [InlineData("$?\r\n")]
    [InlineData("*?\r\n")]
    [InlineData("%?\r\n")]
    [InlineData("~?\r\n")]
    [InlineData("$-1\r\n")]
    [InlineData("$+2\r\nab\r\n")]
    [InlineData("$2147483647\r\n")]
    [InlineData("*-2\r\n")]
    [InlineData("+hello\n")]
    [InlineData("+a\rb\r\n")]
    [InlineData("$1\r\nx\n\r")]
    [InlineData("=4\r\ntext\r\n")]
    [InlineData("!xxx\r\n")]
    [InlineData("_bad\r\n")]
    [InlineData("#1\r\n")]
    [InlineData(":9223372036854775808\r\n")]
    [InlineData(",1e900\r\n")]
    [InlineData("x\r\n")]
    public async Task RejectMalformed(string wire) => await Assert.ThrowsAsync<Resp3ProtocolException>(() => Read(wire));

    [Fact]
    public async Task EnforcesEachLimit()
    {
        foreach (var limit in new Resp3Limits[]
        {
            new(MaxDepth: 2), new(MaxFrameBytes: Frame.Length - 1), new(MaxLineBytes: 3),
            new(MaxAggregateElements: 2), new(MaxMapPairs: 0)
        })
            await Assert.ThrowsAsync<Resp3ProtocolException>(() => Read(Frame, limit));
        Assert.IsType<Resp3Value.Attributed>(await Read(Frame, new(MaxFrameBytes: Frame.Length)));
    }
}
