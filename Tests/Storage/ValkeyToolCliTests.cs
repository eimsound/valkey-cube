using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using ValkeyCube.Protocol;
using ValkeyCube.Tool;
using Xunit;
using static ValkeyCube.Protocol.ValkeyToolContract;
using static ValkeyCube.Protocol.ValkeyToolExitCode;

namespace ValkeyCube.Storage.Tests;

public sealed class ValkeyToolCliTests : IDisposable
{
    private const string Id = "0123456789abcdef0123456789abcdef01234567";
    private readonly string dir = Directory.CreateTempSubdirectory().FullName;
    private string Manifest => Path.Combine(dir, BackupManifestFileName);
    private string Data => Path.Combine(dir, "data");
    private string Spool => Path.Combine(dir, "download", "temp.rdb");
    private string Result => Path.Combine(dir, "result");
    private string Rdb(string shard) => Path.Combine(dir, shard + ".rdb");
    public void Dispose() => Directory.Delete(dir, recursive: true);

    private static byte[] Snapshot()
    {
        byte[] payload = [.. "VALKEY081"u8, 0xff, .. new byte[8]];
        BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(^8), RdbCrc64.Compute(payload.AsSpan(..^8)));
        return payload;
    }

    private static async Task<string> Run(ValkeyToolExitCode expected, string[] args, CancellationToken ct = default)
    {
        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        int result = await ValkeyToolCli.RunAsync(args, stdout, stderr, ct);
        Assert.True(result == (int)expected, $"Expected {expected}, got {result}. {stderr}");
        return stdout.ToString().Trim();
    }

    private string[] Capture(string endpoint, string shard = "s0", string limit = "1048576") =>
        ["capture", VersionFlag, "1", EndpointFlag, endpoint, ShardIdFlag, shard, MaxBytesFlag, limit,
            RdbPathFlag, Rdb(shard), ManifestPathFlag, Manifest, BackupUidFlag, "b", TargetUidFlag, "t"];

    [Fact]
    public async Task HelpVersionAndInvalidArguments()
    {
        foreach (var arg in new[] { "-h", "--help", "help", "--version", "version" })
            Assert.Contains("valkey-tool", await Run(Success, [arg]));
        await Run(Usage, ["bad", VersionFlag, "1"]);
        await Run(Usage, ["capture"]);
        await Run(Usage, ["upload", VersionFlag, "1", ManifestPathFlag]);
        await Run(Usage, ["upload", VersionFlag, "1", ManifestPathFlag, S3BucketFlag, "bucket"]);
        var args = Capture("[::1]:6379");
        foreach (string[] extra in new string[][]
        {
            ["--unknown", "value"], [EndpointFlag, "host:22"], [UsernameFlag, "user"], [PasswordFileFlag, "p"],
            [TlsCaFlag, "ca", TlsCertFlag, "cert"], [TlsServerNameFlag, "host"], [IdleTimeoutSecondsFlag, "0"],
            [ObjectKeyFlag, "a/b"], [ObjectKeyFlag, ".."], [ObjectKeyFlag, "a\\b"], [SlotsFlag, "1-2,2"],
            [SlotsFlag, "16384"], [SlotsFlag, "4-1"], [SlotsFlag, "3,"], [SlotsFlag, "-1"], [S3BucketFlag, "bucket"]
        }) await Run(Usage, [.. args, .. extra]);
        await Run(Usage, args[..^2]);
        await Run(Usage, Capture("localhost:6379", limit: "0"));
        await Run(Usage, Capture("::1:6379"));
        await Run(Usage, Capture("example.com:65536"));
        args[2] = "2";
        await Run(Usage, args);
        await Run(Usage, ["upload", VersionFlag, "1", ManifestPathFlag, Manifest, S3BucketFlag, "b", S3PrefixFlag, "///"]);
        await Run(Usage, ["restore", VersionFlag, "1", ShardIdFlag, "s0", S3BucketFlag, "b", S3PrefixFlag, "p",
            ExpectedManifestSha256Flag, "bad", RdbPathFlag, Spool, DataDirectoryFlag, Data, AppendOnlyFlag, "true"]);
    }

    private async Task Replicate(ValkeyToolExitCode expected, Func<string, string[]> command, string? password = null,
        X509Certificate2? serverCert = null, X509Certificate2? clientCert = null)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var external = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token);
        var run = Run(expected, command(listener.LocalEndpoint.ToString()!), external.Token);
        async Task Serve()
        {
            using var client = await listener.AcceptTcpClientAsync(timeout.Token);
            using var network = client.GetStream();
            using var ssl = serverCert == null ? null : new SslStream(network);
            Stream stream = network;
            if (ssl != null)
            {
                await ssl.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
                {
                    ServerCertificate = serverCert,
                    ClientCertificateRequired = clientCert != null,
                    RemoteCertificateValidationCallback = (_, cert, _, _) => Equals(clientCert, cert)
                }, timeout.Token);
                if (clientCert != null)
                {
                    Assert.True(ssl.IsMutuallyAuthenticated);
                    var remote = Assert.IsType<X509Certificate2>(ssl.RemoteCertificate);
                    Assert.Equal(clientCert.Subject, remote.Subject);
                    Assert.Equal(clientCert.Thumbprint, remote.Thumbprint);
                }
                stream = ssl;
            }
            var pipe = PipeReader.Create(stream, new StreamPipeReaderOptions(leaveOpen: true));
            var reader = new Resp3Reader(pipe);
            async Task Expect(params string[] args)
            {
                var request = Assert.IsType<Resp3Value.Array>(await reader.ReadAsync());
                Assert.Equal(args, request.Items.Select(x => Encoding.UTF8.GetString(Assert.IsType<Resp3Value.BulkString>(x).Payload.Span)));
            }
            if (password != null)
            {
                await Expect("AUTH", "backup", password);
                await stream.WriteAsync("+OK\r\n"u8.ToArray());
            }
            await Expect("REPLCONF", "version", "9.2.0");
            if (expected == ValkeyToolExitCode.Protocol)
            {
                await stream.WriteAsync("-ERR denied\r\n"u8.ToArray());
                return;
            }
            if (expected is ValkeyToolExitCode.Timeout or Cancelled)
            {
                if (expected == Cancelled) external.Cancel();
                Assert.Equal(0, await stream.ReadAsync(new byte[1], timeout.Token));
                return;
            }
            await stream.WriteAsync("+OK\r\n"u8.ToArray());
            await Expect("REPLCONF", "capa", "eof");
            await stream.WriteAsync("+OK\r\n"u8.ToArray());
            await Expect("REPLCONF", "rdb-only", "1");
            await stream.WriteAsync("+OK\r\n"u8.ToArray());
            await Expect("PSYNC", "?", "-1");
            await pipe.CompleteAsync();
            byte[] header = Encoding.ASCII.GetBytes($"+FULLRESYNC {Id} 42\r\n$EOF:{Id}\r\n");
            byte[] packet = [.. header, .. Snapshot(), .. Encoding.ASCII.GetBytes(Id)];
            await stream.WriteAsync(packet);
        }
        var server = Serve();
        await await Task.WhenAny(server, run);
        await Task.WhenAll(server, run).WaitAsync(timeout.Token);
    }

    private static X509Certificate2 Certificate(string name, X509Certificate2? issuer = null)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest($"CN={name}", key, HashAlgorithmName.SHA256);
        var now = DateTimeOffset.UtcNow;
        if (issuer == null)
        {
            request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
            return request.CreateSelfSigned(now.AddDays(-1), now.AddDays(2));
        }
        var san = new SubjectAlternativeNameBuilder();
        san.AddDnsName(name);
        request.CertificateExtensions.Add(san.Build());
        using var leaf = request.Create(issuer, now.AddHours(-1), now.AddDays(1), RandomNumberGenerator.GetBytes(16));
        return leaf.CopyWithPrivateKey(key);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CaptureTrustsSecondRootAndPresentsConfiguredClientCertificate(bool mutual)
    {
        using var oldRoot = Certificate("old");
        using var root = Certificate("current");
        using var server = Certificate("valkey.test", root);
        using var client = mutual ? Certificate("backup.test", root) : null;
        string ca = Path.Combine(dir, "ca.pem");
        File.WriteAllText(ca, oldRoot.ExportCertificatePem() + "\n" + root.ExportCertificatePem());
        List<string> tls = [TlsCaFlag, ca, TlsServerNameFlag, "valkey.test"];
        if (client != null)
        {
            string cert = Path.Combine(dir, "client.pem"), key = Path.Combine(dir, "client.key");
            File.WriteAllText(cert, client.ExportCertificatePem());
            using var privateKey = client.GetECDsaPrivateKey()!;
            File.WriteAllText(key, privateKey.ExportPkcs8PrivateKeyPem());
            tls.AddRange([TlsCertFlag, cert, TlsKeyFlag, key]);
        }
        await Replicate(Success, endpoint => [.. Capture(endpoint), .. tls], serverCert: server, clientCert: client);
        Assert.Equal(Snapshot(), File.ReadAllBytes(Rdb("s0")));
    }

    [Fact]
    public async Task CaptureRejectsInvalidPemAndMismatchedPrivateKey()
    {
        string ca = Path.Combine(dir, "ca.pem"), cert = Path.Combine(dir, "client.pem"), key = Path.Combine(dir, "client.key");
        var capture = Capture("127.0.0.1:1");
        File.WriteAllText(ca, "invalid PEM");
        await Run(Usage, [.. capture, TlsCaFlag, ca]);
        using var root = Certificate("root");
        using var client = Certificate("backup.test", root);
        using var otherKey = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        File.WriteAllText(ca, root.ExportCertificatePem());
        File.WriteAllText(cert, client.ExportCertificatePem());
        File.WriteAllText(key, otherKey.ExportPkcs8PrivateKeyPem());
        await Run(Usage, [.. capture, TlsCaFlag, ca, TlsCertFlag, cert, TlsKeyFlag, key]);
        Assert.False(File.Exists(Rdb("s0")));
    }

    [Fact]
    public async Task CaptureUpsertsShardsAndRejectsConflictsBeforeWriting()
    {
        string password = Path.Combine(dir, "auth");
        File.WriteAllText(password, " pass  \r\n");
        await Replicate(Success, host => [.. Capture(host), SlotsFlag, "10923,0-5460", UsernameFlag, "backup",
            PasswordFileFlag, password], " pass  ");
        await Replicate(Success, host => [.. Capture(host, "s1"), SlotsFlag, "5461-10922"]);
        await Replicate(Success, host => [.. Capture(host), SlotsFlag, "10924,0-5460", ObjectKeyFlag, "s0.rdb"]);
        var json = File.ReadAllText(Manifest);
        var manifest = JsonSerializer.Deserialize(json, ProtocolJsonContext.Default.BackupManifest)!;
        Assert.Equal(["s0", "s1"], manifest.Shards.Select(s => s.ShardId));
        Assert.Equal([new SlotRange(0, 5460), new SlotRange(10924, 10924)], manifest.Shards[0].Slots);
        Assert.Equal(new SlotRange(5461, 10922), Assert.Single(manifest.Shards[1].Slots));
        foreach (var shard in manifest.Shards)
        {
            Assert.Equal(Id, shard.ReplicationId);
            Assert.Equal(42, shard.Offset);
            Assert.Equal(Snapshot(), File.ReadAllBytes(Path.Combine(dir, shard.ObjectKey)));
        }
        var next = Capture("127.0.0.1:1", "s2");
        await Run(Integrity, [.. next, SlotsFlag, "5460"]);
        next[^1] = "wrong";
        await Run(Integrity, next);
        Assert.Equal(json, File.ReadAllText(Manifest));
        Assert.False(File.Exists(Rdb("s2")));
    }

    [Fact]
    public async Task CaptureFailureCodesAndCleanup()
    {
        await Replicate(Integrity, endpoint => Capture(endpoint, limit: "17"));
        await Replicate(ValkeyToolExitCode.Protocol, endpoint => Capture(endpoint));
        await Replicate(ValkeyToolExitCode.Timeout, endpoint => [.. Capture(endpoint), IdleTimeoutSecondsFlag, "1"]);
        await Replicate(Cancelled, endpoint => Capture(endpoint));
        Assert.Empty(Directory.EnumerateFileSystemEntries(dir));
    }

    private sealed class S3Stub : IAsyncDisposable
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

    private string[] S3(S3Stub server, bool secretDirectory) => S3(server.Endpoint, secretDirectory);

    private string[] S3(string endpoint, bool secretDirectory)
    {
        string path = Path.Combine(dir, "credentials");
        if (secretDirectory)
        {
            Directory.CreateDirectory(path);
            File.WriteAllText(Path.Combine(path, S3AccessKeyIdSecretKey), "access\r\n");
            File.WriteAllText(Path.Combine(path, S3SecretAccessKeySecretKey), "secret\n");
            File.WriteAllText(Path.Combine(path, S3SessionTokenSecretKey), "session==\n");
        }
        else File.WriteAllText(path, "# credentials\nAWS_ACCESS_KEY_ID=access\n\nsecretAccessKey=secret\nAWS_SESSION_TOKEN=session==\n");
        return [VersionFlag, "1", S3EndpointFlag, endpoint, S3ForcePathStyleFlag, "true",
            S3BucketFlag, "bucket", S3PrefixFlag, "backup", S3CredentialsFileFlag, path];
    }

    private string[] Upload(string[] s3) =>
        ["upload", .. s3, ManifestPathFlag, Manifest, ResultPathFlag, Result, MaxConcurrencyFlag, "2", PartSizeFlag, "5242880"];

    private string[] Restore(string[] s3, string hash, bool appendOnly, string shard = "s0", string? spool = null, string? data = null) =>
        ["restore", .. s3, RdbPathFlag, spool ?? Spool, DataDirectoryFlag, data ?? Data, AppendOnlyFlag, appendOnly ? "true" : "false",
            ShardIdFlag, shard, ExpectedManifestSha256Flag, hash];

    [Fact]
    public async Task RestoreRejectsOverlappingPathsDirectoriesAndSpoolLinksBeforeDownloading()
    {
        await using var server = new S3Stub();
        var s3 = S3(server, false);
        string other = Directory.CreateDirectory(Path.Combine(dir, "other")).FullName;
        string link = Path.Combine(dir, "link");
        File.CreateSymbolicLink(link, Path.Combine(dir, "credentials"));
        foreach (string spool in new[] { Data, Path.Combine(Data, "spool"), Path.Combine(other, "..", "data", "temp.rdb"), other, link })
            await Run(Usage, Restore(s3, new string('0', 64), false, spool: spool));
        await Run(Usage, Restore(s3, new string('0', 64), false, spool: Data, data: Path.Combine(Data, "nested")));
        Assert.False(Directory.Exists(Data));
        Assert.NotNull(new FileInfo(link).LinkTarget);
    }

    [Fact]
    public async Task ConnectionRefusedIsStorageForS3AndProtocolForCapture()
    {
        using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        await Run(ValkeyToolExitCode.Protocol, Capture(socket.LocalEndPoint!.ToString()!));
        var s3 = S3($"http://{socket.LocalEndPoint}/", false);
        await Replicate(Success, endpoint => Capture(endpoint));
        await Run(ValkeyToolExitCode.Storage, Upload(s3));
        await Run(ValkeyToolExitCode.Storage, Restore(s3, new string('0', 64), false));
    }

    private static string ToolPath => Environment.GetEnvironmentVariable("VALKEY_TOOL_PATH") ?? Path.Combine(AppContext.BaseDirectory, BinaryName);

    [Fact]
    public async Task MissingEnvironmentCredentialsReturnUsage()
    {
        await using var server = new S3Stub();
        var start = new ProcessStartInfo(ToolPath);
        start.Environment.Remove("AWS_ACCESS_KEY_ID");
        start.Environment.Remove("AWS_SECRET_ACCESS_KEY");
        string error = await Execute(start, Usage, Restore(S3(server, false)[..^2], new string('0', 64), false));
        Assert.Contains("AWS_ACCESS_KEY_ID", error);
        Assert.Contains("AWS_SECRET_ACCESS_KEY", error);
    }

    private ToolUploadSummary CheckSummary(S3Stub server, string output)
    {
        Assert.Equal(output, File.ReadAllText(Result));
        var summary = JsonSerializer.Deserialize(output, ProtocolJsonContext.Default.ToolUploadSummary)!;
        var digest = Convert.ToHexStringLower(SHA256.HashData(server.Objects["/bucket/backup/backup-manifest.json"]));
        Assert.Equal(new ToolUploadSummary(1, "b", "t", "backup/backup-manifest.json", digest,
            new FileInfo(Rdb("s0")).Length, 1), summary);
        return summary;
    }

    private async Task<string[]> PrepareRestore(S3Stub server, bool appendOnly)
    {
        var s3 = S3(server, false);
        await Replicate(Success, endpoint => Capture(endpoint));
        var summary = CheckSummary(server, await Run(Success, Upload(s3)));
        return Restore(s3, summary.ManifestSha256, appendOnly);
    }

    [Theory]
    [InlineData(false, "nodes.conf")]
    [InlineData(true, "nodes.conf")]
    [InlineData(true, "appendonlydir/appendonly.aof.1.incr.aof")]
    public async Task RestoreLeavesLiveDataAndSpoolUntouched(bool appendOnly, string extra)
    {
        await using var server = new S3Stub();
        var restore = await PrepareRestore(server, appendOnly);
        await Run(Success, restore);
        File.WriteAllText(Path.Combine(Data, extra), "live");
        File.WriteAllText(Spool, "stale");
        server.Reads.Clear();
        (string, string)[] Contents() => Directory.GetFiles(Data, "*", SearchOption.AllDirectories)
            .Order().Select(path => (path, Convert.ToHexString(File.ReadAllBytes(path)))).ToArray();
        var before = Contents();
        await Run(RestoreConflict, restore);
        Assert.Equal(before, Contents());
        Assert.Equal("stale", File.ReadAllText(Spool));
        Assert.Equal("/bucket/backup/backup-manifest.json", Assert.Single(server.Reads));
    }

    [Fact]
    public async Task RestoreReplacesStaleSpoolOnlyForEmptyDataDirectory()
    {
        await using var server = new S3Stub();
        var restore = await PrepareRestore(server, false);
        Directory.CreateDirectory(Data);
        Directory.CreateDirectory(Path.GetDirectoryName(Spool)!);
        File.WriteAllText(Spool, "interrupted");
        await Run(Success, restore);
        Assert.False(File.Exists(Spool));
        Assert.Equal(Snapshot(), File.ReadAllBytes(Path.Combine(Data, RdbFileName)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RestoreRejectsLinksEvenWhenContentsMatch(bool appendOnly)
    {
        await using var server = new S3Stub();
        var restore = await PrepareRestore(server, appendOnly);
        string target = Path.Combine(dir, "target");
        Directory.CreateDirectory(target);
        Directory.CreateSymbolicLink(Data, target);
        await Run(RestoreConflict, restore);
        Assert.Empty(Directory.GetFileSystemEntries(target));
        Directory.Delete(Data);
        Directory.Delete(target);
        await Run(Success, restore);
        foreach (string path in Directory.GetFiles(Data, "*", SearchOption.AllDirectories))
        {
            File.Move(path, target);
            File.CreateSymbolicLink(path, target);
            await Run(RestoreConflict, restore);
            Assert.Equal(target, new FileInfo(path).LinkTarget);
            File.Delete(path);
            File.Move(target, path);
        }
        foreach (string path in Directory.GetDirectories(Data).Append(Data))
        {
            Directory.Move(path, target);
            Directory.CreateSymbolicLink(path, target);
            await Run(RestoreConflict, restore);
            Assert.Equal(target, new DirectoryInfo(path).LinkTarget);
            Directory.Delete(path);
            Directory.Move(target, path);
        }
    }

    [Fact]
    public async Task RestoreRejectsSpecialFilesBeforeReadingOrDeletingThem()
    {
        if (!OperatingSystem.IsLinux()) return;
        await using var server = new S3Stub();
        var restore = await PrepareRestore(server, false);
        Directory.CreateDirectory(Path.GetDirectoryName(Spool)!);
        await Execute("mkfifo", Spool);
        await Run(Usage, restore);
        Assert.True(File.Exists(Spool));
        File.Delete(Spool);
        await Run(Success, restore);
        string marker = Path.Combine(Data, RestoreMarkerFileName);
        File.Delete(marker);
        await Execute("mkfifo", marker);
        await Run(RestoreConflict, restore);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task UploadAndRestoreReentry(bool secretDirectory, bool appendOnly)
    {
        await using var server = new S3Stub();
        var s3 = S3(server, secretDirectory);
        await Replicate(Success, host => [.. Capture(host), SlotsFlag, ""]);
        var summary = CheckSummary(server, await Run(Success, Upload(s3)));
        string hash = summary.ManifestSha256.ToUpperInvariant();
        await Run(Integrity, Restore(s3, new string('0', 64), appendOnly));
        await Run(Integrity, Restore(s3, hash, appendOnly, "s1"));
        Assert.False(Directory.Exists(Data));
        var restore = Restore(s3, hash, appendOnly);
        Directory.CreateDirectory(Data);
        var foreign = Path.Combine(Data, "nodes.conf");
        File.WriteAllText(foreign, "original");
        server.Reads.Clear();
        await Run(RestoreConflict, restore);
        Assert.Equal("original", File.ReadAllText(Assert.Single(Directory.GetFiles(Data))));
        Assert.False(Directory.Exists(Path.GetDirectoryName(Spool)));
        Assert.Equal("/bucket/backup/backup-manifest.json", Assert.Single(server.Reads));
        File.Delete(foreign);
        await Run(Success, restore);
        Assert.False(File.Exists(Spool));
        var payload = appendOnly ? Path.Combine(Data, AofDirectoryName, AofBaseRdbFileName) : Path.Combine(Data, RdbFileName);
        Assert.Equal(Snapshot(), File.ReadAllBytes(payload));
        var marker = Path.Combine(Data, RestoreMarkerFileName);
        File.WriteAllText(marker, File.ReadAllText(marker).ToUpperInvariant());
        server.Reads.Clear();
        await Run(Success, restore);
        Assert.Equal("/bucket/backup/backup-manifest.json", Assert.Single(server.Reads));
        await Run(RestoreConflict, Restore(s3, hash, !appendOnly));
        if (appendOnly)
        {
            string aof = Path.Combine(Data, AofDirectoryName, AofManifestFileName);
            string original = File.ReadAllText(aof);
            File.AppendAllText(aof, "extra\n");
            await Run(RestoreConflict, restore);
            Assert.Equal(original + "extra\n", File.ReadAllText(aof));
            File.WriteAllText(aof, original);
        }
        var bytes = Snapshot();
        bytes[^1] ^= 1;
        File.WriteAllBytes(payload, bytes);
        await Run(RestoreConflict, restore);
        Assert.Equal(bytes, File.ReadAllBytes(payload));
        Assert.All(server.Reads, path => Assert.EndsWith(BackupManifestFileName, path));
    }

    [Fact]
    public async Task BasicSecretAndDeviceResultWithInvalidRestorePayload()
    {
        await using var server = new S3Stub { ExpectedSessionToken = null };
        var s3 = S3(server, true);
        File.Delete(Path.Combine(dir, "credentials", S3SessionTokenSecretKey));
        await Run(ValkeyToolExitCode.Storage, Restore(s3, new string('1', 64), false));
        File.WriteAllText(Manifest, "{");
        await Run(Integrity, Upload(s3));

        // The S3 hashes agree, but staging must still reject the bad internal CRC and remove the spool.
        byte[] bad = Snapshot();
        bad[^1] ^= 1;
        File.WriteAllBytes(Rdb("s0"), bad);
        var shard = new ShardBackupArtifact("s0", "s0.rdb", bad.Length, Convert.ToHexStringLower(SHA256.HashData(bad)), Id, 1, []);
        BackupManifest manifest = new(1, "b", "t", DateTimeOffset.UtcNow, [shard]);
        File.WriteAllText(Manifest, JsonSerializer.Serialize(manifest, ProtocolJsonContext.Default.BackupManifest));
        var args = Upload(s3);
        if (OperatingSystem.IsLinux()) args[Array.IndexOf(args, ResultPathFlag) + 1] = "/dev/null";
        string output = await Run(Success, args);
        var summary = JsonSerializer.Deserialize(output, ProtocolJsonContext.Default.ToolUploadSummary)!;
        await Run(Integrity, Restore(s3, summary.ManifestSha256, false));
        Assert.False(File.Exists(Spool));
        Assert.Empty(Directory.EnumerateFileSystemEntries(Data));
    }

    [Fact]
    public async Task UploadRejectsEscapingPathsBeforePublication()
    {
        await using var server = new S3Stub();
        var s3 = S3(server, true);
        string link = Path.Combine(dir, "linked");
        File.CreateSymbolicLink(link, Path.Combine(dir, "credentials", S3SecretAccessKeySecretKey));
        foreach (string key in new[] { "../outside", "/absolute", "sub/../outside", "linked" })
        {
            var shard = new ShardBackupArtifact("s0", key, 6, new string('a', 64), Id, 1, []);
            BackupManifest manifest = new(1, "b", "t", DateTimeOffset.UtcNow, [shard]);
            File.WriteAllText(Manifest, JsonSerializer.Serialize(manifest, ProtocolJsonContext.Default.BackupManifest));
            await Run(Integrity, Upload(s3));
        }
        Assert.Empty(server.Objects);
    }

    private sealed class DockerFactAttribute : FactAttribute
    {
        public DockerFactAttribute()
        {
            if (Environment.GetEnvironmentVariable("VALKEY_DOCKER_TEST") != "1")
                Skip = "Set VALKEY_DOCKER_TEST=1 to run against valkey/valkey:9";
        }
    }

    private static Task<string> Execute(string executable, params string[] args) =>
        Execute(new ProcessStartInfo(executable), Success, args);

    private static async Task<string> Execute(ProcessStartInfo start, ValkeyToolExitCode expected, string[] args)
    {
        start.RedirectStandardOutput = start.RedirectStandardError = true;
        foreach (var arg in args) start.ArgumentList.Add(arg);
        using var process = Process.Start(start)!;
        var output = process.StandardOutput.ReadToEndAsync();
        var error = process.StandardError.ReadToEndAsync();
        try { await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(30)); }
        catch (TimeoutException) { process.Kill(entireProcessTree: true); throw; }
        Assert.True(process.ExitCode == (int)expected, $"{start.FileName} exited {process.ExitCode}. {await error}");
        return (await (expected == Success ? output : error)).Trim();
    }

    private static Task<string> Docker(params string[] args) => Execute("docker", args);

    private static async Task<ValkeyEndpoint> Ready(string id)
    {
        await Docker("exec", id, "sh", "-c",
            "for i in $(seq 1 100); do [ \"$(valkey-cli ping)\" = PONG ] && exit 0; sleep 0.1; done; exit 1");
        string address = await Docker("port", id, "6379/tcp");
        return new("127.0.0.1", int.Parse(address.Split(':')[1]));
    }

    [DockerFact]
    public async Task CompiledToolRestoresLiveKeysFromDisklessBackup()
    {
        string tool = ToolPath;
        await using var server = new S3Stub();
        var s3 = S3(server, true);
        string source = await Docker("run", "-d", "-p", "127.0.0.1::6379", "valkey/valkey:9", "valkey-server",
            "--save", "", "--repl-diskless-sync-delay", "0");
        try
        {
            var endpoint = await Ready(source);
            using var client = await ValkeyClient.ConnectAsync(new(endpoint));
            await client.Hello3Async();
            await client.ExecuteAsync(["MSET", "first", "alpha", "second", "beta"]);
            await Execute(tool, Capture($"{endpoint.Host}:{endpoint.Port}"));
            await Docker("cp", Rdb("s0"), source + ":/data/check.rdb");
            Assert.Contains("RDB looks OK", await Docker("exec", source, "valkey-check-rdb", "/data/check.rdb"));
            var summary = CheckSummary(server, await Execute(tool, Upload(s3)));
            var restore = Restore(s3, summary.ManifestSha256, true);
            await Execute(tool, restore);
            await Execute(tool, restore);

            // Use the host UID so the image entrypoint leaves restored bind-mount ownership intact.
            string target = await Docker("run", "-d", "-p", "127.0.0.1::6379", "--user", await Execute("id", "-u"),
                "-v", Data + ":/data", "valkey/valkey:9", "valkey-server", "--save", "", "--appendonly", "yes");
            try
            {
                using var restored = await ValkeyClient.ConnectAsync(new(await Ready(target)));
                await restored.Hello3Async();
                var reply = Assert.IsType<Resp3Value.Array>(await restored.ExecuteAsync(["MGET", "first", "second"]));
                Assert.Equal(["alpha", "beta"], reply.Items.Select(item =>
                    Encoding.UTF8.GetString(Assert.IsType<Resp3Value.BulkString>(item).Payload.Span)));
                await Execute(new ProcessStartInfo(tool), RestoreConflict, restore);
            }
            finally { await Docker("rm", "-fv", target); }
        }
        finally { await Docker("rm", "-fv", source); }
    }
}
