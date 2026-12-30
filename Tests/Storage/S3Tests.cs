using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Xml.Linq;
using Amazon.Runtime;
using Amazon.S3;
using ValkeyCube.Protocol;
using Xunit;

namespace ValkeyCube.Storage.Tests;

public sealed class S3Tests : IAsyncDisposable
{
    private const int PartSize = 5 * 1024 * 1024;
    private const string Key = "/bucket/prefix/shard.rdb";
    private const string Manifest = "/bucket/prefix/backup-manifest.json";
    private readonly string dir = Directory.CreateDirectory(Guid.NewGuid().ToString("N")).FullName;
    private string Source => Path.Combine(dir, "original");
    private string Destination => Path.Combine(dir, "download");
    private readonly HttpListener listener = new();
    private readonly Task server;
    private readonly S3ArtifactStore store;
    private readonly ConcurrentQueue<string> events = new();
    private readonly Dictionary<string, byte[]> objects = [];
    private readonly SortedDictionary<int, byte[]> parts = [];
    private int failParts;
    private bool corrupt;

    public S3Tests()
    {
        using var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        var uri = new Uri($"http://{probe.LocalEndpoint}/");
        probe.Stop();
        listener.Prefixes.Add(uri.AbsoluteUri);
        listener.Start();
        server = RunAsync();
        store = new S3ArtifactStore(new(uri, "bucket", "prefix", "us-east-1", true, new BasicAWSCredentials("access", "secret"), PartSize, 2));
    }

    public async ValueTask DisposeAsync()
    {
        store.Dispose();
        listener.Stop();
        await server;
        listener.Close();
        Directory.Delete(dir, true);
    }

    private async Task RunAsync()
    {
        while (listener.IsListening)
        {
            HttpListenerContext ctx;
            try { ctx = await listener.GetContextAsync(); }
            catch (Exception e) when (!listener.IsListening && e is HttpListenerException or ObjectDisposedException) { return; }
            using var response = ctx.Response;
            var req = ctx.Request;
            var path = req.Url!.AbsolutePath;
            using var data = new MemoryStream();
            await req.InputStream.CopyToAsync(data);
            byte[] body = data.ToArray();
            byte[] reply = [];
            response.ContentType = "application/xml";
            string? number = req.QueryString["partNumber"];
            switch (req.HttpMethod)
            {
                case "POST" when req.Url.Query.Contains("uploads"):
                    events.Enqueue("start");
                    reply = "<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>prefix/shard.rdb</Key><UploadId>u</UploadId></InitiateMultipartUploadResult>"u8.ToArray();
                    break;
                case "PUT" when number != null:
                    events.Enqueue("part " + number);
                    if (number == "1" && failParts-- > 0)
                    {
                        response.StatusCode = 503;
                        reply = "<Error><Code>SlowDown</Code><Message>retry</Message></Error>"u8.ToArray();
                        break;
                    }
                    parts.Add(int.Parse(number), body);
                    response.Headers.Add("ETag", $"\"etag{number}\"");
                    break;
                case "POST":
                    events.Enqueue("complete");
                    var order = XDocument.Parse(Encoding.UTF8.GetString(body)).Descendants()
                        .Where(x => x.Name.LocalName == "PartNumber").Select(x => int.Parse(x.Value));
                    objects[path] = order.SelectMany(i => parts[i]).ToArray();
                    reply = "<CompleteMultipartUploadResult><ETag>\"done\"</ETag></CompleteMultipartUploadResult>"u8.ToArray();
                    break;
                case "PUT":
                    events.Enqueue("put " + path);
                    if (req.Headers["If-None-Match"] != "*" ||
                        req.Headers["x-amz-checksum-sha256"] != Convert.ToBase64String(SHA256.HashData(body)))
                        response.StatusCode = 400;
                    else objects[path] = body;
                    response.Headers.Add("ETag", "\"put\"");
                    break;
                case "GET":
                    events.Enqueue("get " + path);
                    reply = objects[path].ToArray();
                    if (corrupt) reply[0] ^= 1;
                    break;
                case "DELETE":
                    events.Enqueue("abort");
                    response.StatusCode = 204;
                    break;
                default: response.StatusCode = 400; break;
            }
            response.ContentLength64 = reply.Length;
            await response.OutputStream.WriteAsync(reply);
        }
    }

    private ShardBackupArtifact Artifact(int size)
    {
        byte[] bytes = RandomNumberGenerator.GetBytes(size);
        File.WriteAllBytes(Source, bytes);
        return new("shard", "shard.rdb", size, Convert.ToHexStringLower(SHA256.HashData(bytes)),
            new string('f', 40), 123, [new SlotRange(0, 16383)]);
    }

    private Task Commit(ShardBackupArtifact artifact) => store.UploadBackupAsync(
        new(1, "backup", "target", DateTimeOffset.UtcNow, [artifact]), new Dictionary<string, string> { ["shard"] = Source });

    [Fact]
    public async Task InvalidManifestCannotPublish()
    {
        var artifact = Artifact(256);
        await Assert.ThrowsAsync<InvalidDataException>(() => Commit(artifact with { Slots = [new(0, 10), new(10, 20)] }));
        await Assert.ThrowsAsync<InvalidDataException>(() => Commit(artifact with { ObjectKey = "backup-manifest.json" }));
        await Assert.ThrowsAsync<InvalidDataException>(() => Commit(artifact with { Slots = [new(100, 16384)] }));
        await Assert.ThrowsAsync<ArgumentException>(() => Commit(artifact with { ObjectKey = "../outside" }));
        Assert.Empty(events);
    }

    [Fact]
    public async Task SinglePutCommitLastAndVerifiedDownload()
    {
        var artifact = Artifact(256);
        await Commit(artifact);
        Assert.Equal(["put " + Key, "get " + Key, "put " + Manifest], events.ToArray());
        var read = Assert.Single((await store.DownloadManifestAsync()).Shards);
        Assert.Equal(artifact.Sha256, read.Sha256);
        Assert.Equal(new SlotRange(0, 16383), Assert.Single(read.Slots));
        await store.DownloadAsync(read, Destination);
        Assert.Equal(File.ReadAllBytes(Source), File.ReadAllBytes(Destination));
    }

    [Fact]
    public async Task MultipartRetriesAndReassemblesInOrder()
    {
        failParts = 1;
        var artifact = Artifact(PartSize + 127);
        await Commit(artifact);
        Assert.Equal(2, events.Count(x => x == "part 1"));
        Assert.Contains("part 2", events);
        Assert.Equal(["complete", "get " + Key, "put " + Manifest], events.TakeLast(3).ToArray());
        Assert.Equal(PartSize, parts[1].Length);
        Assert.Equal(127, parts[2].Length);
        Assert.Equal(File.ReadAllBytes(Source), objects[Key]);
    }

    [Fact]
    public async Task ExhaustionAbortsWithoutManifest()
    {
        failParts = 3;
        await Assert.ThrowsAsync<AmazonS3Exception>(() => Commit(Artifact(PartSize + 10)));
        Assert.Equal(3, events.Count(x => x == "part 1"));
        Assert.Equal("abort", events.Last());
        Assert.Empty(objects);
    }

    [Fact]
    public async Task RejectBadHashesAndLengthsWithoutPublication()
    {
        var artifact = Artifact(200);
        await Assert.ThrowsAsync<InvalidDataException>(() => Commit(artifact with { Length = 199 }));
        await Assert.ThrowsAsync<InvalidDataException>(() => Commit(artifact with { Sha256 = new string('0', 64) }));
        Assert.Empty(events);
        corrupt = true;
        await Assert.ThrowsAsync<InvalidDataException>(() => Commit(artifact));
        Assert.False(objects.ContainsKey(Manifest));
        await Assert.ThrowsAsync<InvalidDataException>(() => store.DownloadAsync(artifact, Destination));
        await Assert.ThrowsAsync<InvalidDataException>(() => store.DownloadAsync(artifact with { Length = 201 }, Destination));
        Assert.Equal(Source, Assert.Single(Directory.GetFiles(dir)));
    }
}
