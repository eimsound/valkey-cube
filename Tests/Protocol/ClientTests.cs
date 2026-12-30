using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Xunit;
using static ValkeyCube.Protocol.Tests.Loopback;

namespace ValkeyCube.Protocol.Tests;

public sealed class ClientTests
{
    private sealed class PartialWriteStream(CancellationTokenSource? cancellation) : MemoryStream
    {
        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken ct = default)
        {
            await base.WriteAsync(buffer[..3], ct);
            await Task.Yield();
            cancellation?.Cancel();
            ct.ThrowIfCancellationRequested();
            throw new IOException("Write failed after partial transmission");
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PartialWriteIsAmbiguousAndClosesSession(bool cancel)
    {
        using var cancellation = new CancellationTokenSource();
        using var stream = new PartialWriteStream(cancel ? cancellation : null);
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        using var client = new ValkeyClient(new(socket, stream, null), new(new("unused", 6379)));
        var error = await Assert.ThrowsAsync<AmbiguousCommandOutcomeException>(() => client.PingAsync(cancellation.Token));
        if (cancel) Assert.IsAssignableFrom<OperationCanceledException>(error.InnerException);
        else Assert.IsType<IOException>(error.InnerException);
        Assert.Equal("*1\r"u8.ToArray(), stream.ToArray());
        Assert.False(stream.CanWrite);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => client.PingAsync());
    }

    private sealed class FailedFlushStream : MemoryStream
    {
        public override Task FlushAsync(CancellationToken cancellationToken) =>
            Task.FromException(new InvalidOperationException("Flush failed"));
    }

    [Fact]
    public async Task FlushFailureAfterCompleteWriteIsAmbiguous()
    {
        using var stream = new FailedFlushStream();
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        using var client = new ValkeyClient(new(socket, stream, null), new(new("unused", 6379)));
        var error = await Assert.ThrowsAsync<AmbiguousCommandOutcomeException>(() => client.PingAsync());
        Assert.IsType<InvalidOperationException>(error.InnerException);
        Assert.Equal("*1\r\n$4\r\nPING\r\n"u8.ToArray(), stream.ToArray());
        Assert.False(stream.CanWrite);
    }

    [Fact]
    public async Task EmptyCommandFailsBeforeWriting()
    {
        using var server = new Loopback();
        var peer = server.Respond(async s => Assert.Equal(0, await s.ReadAsync(new byte[1])));
        using var client = await ValkeyClient.ConnectAsync(server.Options);
        await Assert.ThrowsAsync<ArgumentException>(() => client.ExecuteAsync(Array.Empty<string>()));
        await peer;
    }

    [Theory]
    [InlineData("disconnect")]
    [InlineData("timeout")]
    [InlineData("cancel")]
    [InlineData("partial")]
    public async Task LostAcknowledgementIsAmbiguousAndClosesSession(string failure)
    {
        using var server = new Loopback();
        using var cancel = new CancellationTokenSource();
        var peer = server.Respond(async stream =>
        {
            await Expect(stream, "CONFIG", "SET", "maxmemory", "100");
            if (failure == "disconnect") return;
            if (failure == "partial") { await Send(stream, "+O"); return; }
            if (failure == "cancel") cancel.Cancel();
            Assert.Equal(0, await stream.ReadAsync(new byte[1]));
        });
        using var client = await ValkeyClient.ConnectAsync(server.Options with { CommandTimeout = TimeSpan.FromMilliseconds(500) });
        await Assert.ThrowsAsync<AmbiguousCommandOutcomeException>(() => client.ConfigSetAsync("maxmemory", "100", cancel.Token));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => client.PingAsync());
        await peer;
        Assert.False(server.Pending);
    }

    [Theory]
    [InlineData("|0\r\n>1\r\n+event\r\n")]
    [InlineData("*1\r\n>0\r\n")]
    [InlineData("^bad\r\n")]
    public async Task PushOrFramingErrorPoisonsSession(string wire)
    {
        using var server = new Loopback();
        var peer = server.Respond(async s =>
        {
            await Expect(s, "PING");
            await Send(s, wire);
            Assert.Equal(0, await s.ReadAsync(new byte[1]));
        });
        using var client = await ValkeyClient.ConnectAsync(server.Options);
        var error = await Assert.ThrowsAsync<AmbiguousCommandOutcomeException>(() => client.PingAsync());
        Assert.IsType<Resp3ProtocolException>(error.InnerException);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => client.PingAsync());
        await peer;
    }

    [Fact]
    public async Task NoDialOnMovedNoMeetByNameAndNoConcurrentWrites()
    {
        using var forbidden = new Loopback();
        using var server = new Loopback();
        TaskCompletionSource resume = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var peer = server.Respond(async s =>
        {
            await Expect(s, "PING");
            await resume.Task;
            await Send(s, $"-MOVED 1 127.0.0.1:{forbidden.Options.Endpoint.Port}\r\n");
            await Expect(s, "PING");
            await Send(s, "+PONG\r\n");
        });
        using var client = await ValkeyClient.ConnectAsync(server.Options);
        await Assert.ThrowsAsync<ArgumentException>(() => client.ClusterMeetAsync("localhost", 6379));
        var ping = client.PingAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => client.PingAsync());
        resume.SetResult();
        await Assert.ThrowsAsync<Resp3ServerException>(() => ping);
        Assert.Equal("PONG", await client.PingAsync());
        await peer;
        Assert.False(forbidden.Pending);
    }

    [Fact]
    public async Task PlannedCommandsUseExactSafeForms()
    {
        using var server = new Loopback();
        var peer = server.Respond(async s =>
        {
            foreach (string[] args in new string[][]
            {
                ["CLUSTER", "MEET", "::1", "6379"], ["CLUSTER", "FAILOVER"],
                ["CLUSTER", "MIGRATESLOTS", "SLOTSRANGE", "1", "2", "4", "5", "NODE", "id", "AUTH", "user", "secret"],
                ["CLUSTER", "CANCELSLOTMIGRATIONS"], ["SENTINEL", "FAILOVER", "primary", "COORDINATED"]
            })
            {
                await Expect(s, args);
                await Send(s, "+OK\r\n");
            }
        });
        using var client = await ValkeyClient.ConnectAsync(server.Options);
        await Assert.ThrowsAsync<ArgumentException>(() => client.ClientKillUserAsync(" "));
        await Assert.ThrowsAsync<ArgumentException>(() => client.AclGetUserAsync(" "));
        await Assert.ThrowsAsync<ArgumentException>(() => client.ClusterReplicateAsync(" "));
        await Assert.ThrowsAsync<ArgumentException>(() => client.ClusterForgetAsync(""));
        await Assert.ThrowsAsync<ArgumentException>(() => client.ClusterMigrateSlotsAsync([new(1, 2)], " ", new("a", "b")));
        await Assert.ThrowsAsync<ArgumentNullException>(() => client.ClusterMigrateSlotsAsync([new(1, 2)], "id", null!));
        await Assert.ThrowsAsync<ArgumentException>(() => client.SentinelSetAsync("primary", []));
        await Assert.ThrowsAsync<ArgumentException>(() => client.SentinelSetAsync(" ", "option", "value"));
        await Assert.ThrowsAsync<ArgumentException>(() => client.SentinelMasterAsync(" "));
        await Assert.ThrowsAsync<ArgumentException>(() => client.SentinelResetAsync(" "));
        await client.ClusterMeetAsync("::1", 6379);
        await client.ClusterFailoverAsync();
        await client.ClusterMigrateSlotsAsync([new(1, 2), new(4, 5)], "id", new("user", "secret"));
        await client.ClusterCancelSlotMigrationsAsync();
        await client.SentinelFailoverCoordinatedAsync("primary");
        await peer;
    }

    private static X509Certificate2 Root()
    {
        using var key = ECDsa.Create();
        var request = new CertificateRequest("CN=Root", key, HashAlgorithmName.SHA256);
        request.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(request.PublicKey, false));
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        return request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(3));
    }

    [Fact]
    public void PemBundleOwnsRotatingAnchorsAndOptionalClientIdentity()
    {
        using var first = Root();
        using var second = Root();
        using var leaf = Leaf(second);
        using var key = leaf.GetECDsaPrivateKey()!;
        var anchors = first.ExportCertificatePem() + "\n" + second.ExportCertificatePem();
        var certificate = leaf.ExportCertificatePem();
        using var serverOnly = new ValkeyTlsPem(anchors, certificate);
        Assert.Null(serverOnly.Options("approved.test").ClientCertificate);
        Assert.Equal(leaf.SerialNumber, serverOnly.Leaf.SerialNumber);
        Assert.Equal(leaf.GetCertHashString(HashAlgorithmName.SHA256), serverOnly.Leaf.Sha256Fingerprint);
        Assert.Throws<CryptographicException>(() => new ValkeyTlsPem("", certificate));
        ValkeyTlsOptions options;
        using (var mutual = new ValkeyTlsPem(anchors, certificate, key.ExportPkcs8PrivateKeyPem()))
        {
            options = mutual.Options("approved.test");
            Assert.False(options.AllowTlsResume);
            Assert.Equal([first, second], options.TrustAnchors);
            Assert.True(options.ClientCertificate!.HasPrivateKey);
        }
        Assert.All(options.TrustAnchors, anchor => Assert.Equal(IntPtr.Zero, anchor.Handle));
        Assert.Equal(IntPtr.Zero, options.ClientCertificate!.Handle);
    }

    [Fact]
    public async Task CancellationBeforeWriteClosesWithoutSending()
    {
        using var server = new Loopback();
        var peer = server.Respond(async s => Assert.Equal(0, await s.ReadAsync(new byte[1])));
        using var client = await ValkeyClient.ConnectAsync(server.Options);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => client.PingAsync(new CancellationToken(true)));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => client.PingAsync());
        await peer;
    }

    [Fact]
    public async Task TrustBundleAcceptsBothIssuersDuringRotation()
    {
        using var server = new Loopback();
        using var oldCa = Root();
        using var newCa = Root();
        Assert.Throws<ArgumentException>(() => new ValkeyTlsOptions("approved.test", []));
        var options = server.Options with { Tls = new("approved.test", [oldCa, newCa]) };
        foreach (var issuer in new[] { oldCa, newCa })
        {
            using var leaf = Leaf(issuer);
            var peer = server.Respond(async stream =>
            {
                using var ssl = new SslStream(stream);
                await ssl.AuthenticateAsServerAsync(leaf);
                await Expect(ssl, "PING");
                await Send(ssl, "+PONG\r\n");
            });
            using var client = await ValkeyClient.ConnectAsync(options);
            Assert.Equal("PONG", await client.PingAsync());
            Assert.Equal(leaf.SerialNumber, client.RemoteCertificate?.SerialNumber);
            await peer;
        }
    }

    [Fact]
    public async Task MutualTlsPresentsConfiguredClientCertificate()
    {
        using var server = new Loopback();
        using var root = Root();
        using var serverLeaf = Leaf(root);
        using var clientLeaf = Leaf(root);
        var peer = server.Respond(async s =>
        {
            using var ssl = new SslStream(s);
            await ssl.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
            {
                ServerCertificate = serverLeaf,
                ClientCertificateRequired = true,
                RemoteCertificateValidationCallback = (_, cert, _, _) => clientLeaf.Equals(cert)
            });
            Assert.True(ssl.IsMutuallyAuthenticated);
            await Expect(ssl, "PING");
            await Send(ssl, "+PONG\r\n");
        });
        using var client = await ValkeyClient.ConnectAsync(server.Options with
        {
            Tls = new("approved.test", root, clientLeaf)
        });
        Assert.Equal("PONG", await client.PingAsync());
        await peer;
    }

    private static X509Certificate2 Leaf(X509Certificate2 issuer)
    {
        using var key = ECDsa.Create();
        var request = new CertificateRequest("CN=ignored", key, HashAlgorithmName.SHA256);
        SubjectAlternativeNameBuilder san = new();
        san.AddDnsName("approved.test");
        san.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(san.Build());
        request.CertificateExtensions.Add(X509AuthorityKeyIdentifierExtension.CreateFromCertificate(issuer, true, false));
        using var cert = request.Create(issuer, DateTimeOffset.UtcNow.AddHours(-1), DateTimeOffset.UtcNow.AddDays(1),
            RandomNumberGenerator.GetBytes(16));
        return cert.CopyWithPrivateKey(key);
    }

    [Theory]
    [InlineData("approved.test", true)]
    [InlineData("approved.test", false)]
    [InlineData("ignored", true)]
    public async Task FullHandshakeValidatesSanAndRootBeforeCredentials(string host, bool trusted)
    {
        using var server = new Loopback();
        using var root = Root();
        using var wrongRoot = Root();
        var tls = new ValkeyTlsOptions(host, trusted ? root : wrongRoot, AllowTlsResume: false);
        bool valid = trusted && host == "approved.test";
        for (int i = 0; i < 2; i++)
        {
            using var leaf = Leaf(root);
            var peer = server.Respond(async s =>
            {
                using var ssl = new SslStream(s);
                try
                {
                    await ssl.AuthenticateAsServerAsync(leaf);
                    if (valid)
                    {
                        await Expect(ssl, "AUTH", "secret");
                        await Send(ssl, "+OK\r\n");
                    }
                    else Assert.Equal(0, await ssl.ReadAsync(new byte[1]));
                }
                catch (Exception e) when (!valid && e is AuthenticationException or IOException) { }
            });
            var connect = ValkeyClient.ConnectAsync(server.Options with { Tls = tls });
            if (!valid) await Assert.ThrowsAsync<AuthenticationException>(() => connect);
            else
            {
                using var client = await connect;
                var info = Assert.IsType<RemoteCertificateInfo>(client.RemoteCertificate);
                Assert.Equal(leaf.SerialNumber, info.SerialNumber);
                Assert.Equal(leaf.GetCertHashString(HashAlgorithmName.SHA256), info.Sha256Fingerprint);
                Assert.Contains(host, info.DnsNames);
                Assert.Contains("127.0.0.1", info.IpAddresses);
                await client.ExecuteAsync(["AUTH", "secret"]);
            }
            await peer;
        }
    }
}
