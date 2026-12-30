using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace ValkeyCube.Storage.Tests;

internal sealed class S3Stub : IAsyncDisposable
{
    private readonly HttpListener listener = new();
    private readonly Task server;
    public string Endpoint { get; }
    public ConcurrentDictionary<string, byte[]> Objects { get; } = new();
    public ConcurrentQueue<string> Reads { get; } = new();
    public string? ExpectedSessionToken { get; init; } = "session==";

    public S3Stub()
    {
        using var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        Endpoint = $"http://{probe.LocalEndpoint}/";
        probe.Stop();
        listener.Prefixes.Add(Endpoint);
        listener.Start();
        server = Serve();
    }

    private async Task Serve()
    {
        while (listener.IsListening)
        {
            HttpListenerContext ctx;
            try { ctx = await listener.GetContextAsync(); }
            catch (Exception e) when (!listener.IsListening && e is HttpListenerException or ObjectDisposedException) { return; }
            using var response = ctx.Response;
            var request = ctx.Request;
            string key = request.Url!.AbsolutePath;
            if (request.Headers["Authorization"]?.Contains("Credential=access/") != true ||
                request.Headers["x-amz-security-token"] != ExpectedSessionToken)
            {
                response.StatusCode = 403;
                continue;
            }
            if (request.HttpMethod == "PUT")
            {
                using var buffer = new MemoryStream();
                await request.InputStream.CopyToAsync(buffer);
                if (!Objects.TryAdd(key, buffer.ToArray())) response.StatusCode = 412;
                response.ContentLength64 = 0;
            }
            else if (request.HttpMethod == "GET" && Objects.TryGetValue(key, out var data))
            {
                Reads.Enqueue(key);
                response.ContentLength64 = data.Length;
                await response.OutputStream.WriteAsync(data);
            }
            else response.StatusCode = 404;
        }
    }

    public async ValueTask DisposeAsync()
    {
        listener.Stop();
        await server;
        listener.Close();
    }
}
