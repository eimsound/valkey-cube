using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Xunit;

namespace ValkeyCube.Protocol.Tests;

internal sealed class Loopback : IDisposable
{
    private readonly TcpListener listener = new(IPAddress.Loopback, 0);
    public ValkeyClientOptions Options { get; }
    public CancellationTokenSource Timeout { get; } = new(TimeSpan.FromSeconds(10));

    public Loopback()
    {
        listener.Start();
        Options = new(new("127.0.0.1", ((IPEndPoint)listener.LocalEndpoint).Port));
    }

    public async Task Respond(Func<NetworkStream, Task> action)
    {
        using var peer = await listener.AcceptTcpClientAsync(Timeout.Token);
        using var stream = peer.GetStream();
        await action(stream).WaitAsync(Timeout.Token);
    }

    public bool Pending => listener.Pending();

    public static async Task Expect(Stream stream, params string[] args)
    {
        var input = PipeReader.Create(stream, new StreamPipeReaderOptions(leaveOpen: true));
        var request = Assert.IsType<Resp3Value.Array>(await new Resp3Reader(input).ReadAsync());
        Assert.Equal(args, request.Items.Select(x => Encoding.UTF8.GetString(Assert.IsType<Resp3Value.BulkString>(x).Payload.Span)));
        await input.CompleteAsync();
    }

    public static Task Send(Stream stream, string text) => stream.WriteAsync(Encoding.ASCII.GetBytes(text)).AsTask();

    public void Dispose()
    {
        listener.Dispose();
        Timeout.Dispose();
    }
}
