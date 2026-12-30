using System.IO.Pipelines;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace ValkeyCube.Protocol;

public sealed record ValkeyEndpoint(string Host, int Port);
public sealed record ValkeyTlsOptions(string TargetHost, IReadOnlyList<X509Certificate2> TrustAnchors,
    X509Certificate2? ClientCertificate = null, bool AllowTlsResume = false)
{
    public IReadOnlyList<X509Certificate2> TrustAnchors { get; } =
        TrustAnchors is { Count: > 0 } && TrustAnchors.All(c => c != null)
            ? Array.AsReadOnly(TrustAnchors.ToArray())
            : throw new ArgumentException("At least one CA certificate is required", nameof(TrustAnchors));

    public ValkeyTlsOptions(string TargetHost, X509Certificate2 RootCa,
        X509Certificate2? ClientCertificate = null, bool AllowTlsResume = false)
        : this(TargetHost, [RootCa], ClientCertificate, AllowTlsResume) { }
}

public sealed record ValkeyClientOptions(ValkeyEndpoint Endpoint)
{
    public TimeSpan CommandTimeout { get; init; } = TimeSpan.FromSeconds(10);
    public ValkeyTlsOptions? Tls { get; init; }
    public Resp3Limits Limits { get; init; } = new();
}

public sealed record RemoteCertificateInfo
{
    public string Sha256Fingerprint { get; }
    public string SerialNumber { get; }
    public string Issuer { get; }
    public string Subject { get; }
    public DateTimeOffset NotBefore { get; }
    public DateTimeOffset NotAfter { get; }
    public IReadOnlyList<string> DnsNames { get; }
    public IReadOnlyList<string> IpAddresses { get; }

    internal RemoteCertificateInfo(X509Certificate2 leaf)
    {
        Sha256Fingerprint = leaf.GetCertHashString(HashAlgorithmName.SHA256);
        SerialNumber = leaf.SerialNumber;
        Issuer = leaf.Issuer;
        Subject = leaf.Subject;
        NotBefore = leaf.NotBefore.ToUniversalTime();
        NotAfter = leaf.NotAfter.ToUniversalTime();
        var san = leaf.Extensions.OfType<X509SubjectAlternativeNameExtension>().SingleOrDefault();
        DnsNames = Array.AsReadOnly(san?.EnumerateDnsNames().ToArray() ?? []);
        IpAddresses = Array.AsReadOnly(san?.EnumerateIPAddresses().Select(ip => ip.ToString()).ToArray() ?? []);
    }
}

public sealed class AmbiguousCommandOutcomeException(Exception cause)
    : IOException("Command may have been sent without a confirmed response. Observe state before retrying.", cause);

internal sealed class ValkeyTransport(Socket socket, Stream stream, RemoteCertificateInfo? certificate) : IDisposable
{
    internal Stream Stream => stream;
    internal RemoteCertificateInfo? Certificate => certificate;

    internal static async Task<ValkeyTransport> ConnectAsync(ValkeyClientOptions options, CancellationToken ct)
    {
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        Stream? stream = null;
        try
        {
            using var deadline = Deadline(options.CommandTimeout, ct);
            await socket.ConnectAsync(options.Endpoint.Host, options.Endpoint.Port, deadline.Token);
            stream = new NetworkStream(socket, ownsSocket: true);
            if (options.Tls is not { } tls) return new(socket, stream, null);
            ArgumentException.ThrowIfNullOrWhiteSpace(tls.TargetHost);
            var ssl = new SslStream(stream);
            stream = ssl;
            var auth = new SslClientAuthenticationOptions
            {
                TargetHost = tls.TargetHost,
                AllowTlsResume = tls.AllowTlsResume,
                AllowRenegotiation = false,
                CertificateChainPolicy = new()
                {
                    TrustMode = X509ChainTrustMode.CustomRootTrust,
                    ApplicationPolicy = { new Oid("1.3.6.1.5.5.7.3.1") },
                    DisableCertificateDownloads = true,
                    RevocationMode = X509RevocationMode.NoCheck
                },
                ClientCertificates = tls.ClientCertificate is null ? null : new X509CertificateCollection { tls.ClientCertificate }
            };
            auth.CertificateChainPolicy.CustomTrustStore.AddRange(tls.TrustAnchors.ToArray());
            await ssl.AuthenticateAsClientAsync(auth, deadline.Token);
            if (ssl.RemoteCertificate is not X509Certificate2 leaf ||
                !leaf.MatchesHostname(tls.TargetHost, allowCommonName: false))
                throw new System.Security.Authentication.AuthenticationException("Server SAN mismatch");
            return new(socket, ssl, new(leaf));
        }
        catch
        {
            socket.Dispose();
            stream?.Dispose();
            throw;
        }
    }

    internal static CancellationTokenSource Deadline(TimeSpan timeout, CancellationToken ct)
    {
        if (timeout <= TimeSpan.Zero || timeout.TotalMilliseconds > uint.MaxValue - 1)
            throw new ArgumentOutOfRangeException(nameof(timeout));
        var source = CancellationTokenSource.CreateLinkedTokenSource(ct);
        source.CancelAfter(timeout);
        return source;
    }

    public void Dispose()
    {
        socket.Dispose();
        stream.Dispose();
    }
}

/// <summary>A single session. Discard after any transport, cancellation or framing failure.</summary>
public sealed class ValkeyClient : IDisposable, IAsyncDisposable
{
    private readonly ValkeyTransport connection;
    private readonly PipeReader pipe;
    private readonly Resp3Reader reader;
    private readonly TimeSpan timeout;
    private int busy;
    private int disposed;
    public RemoteCertificateInfo? RemoteCertificate => connection.Certificate;

    internal ValkeyClient(ValkeyTransport connection, ValkeyClientOptions options)
    {
        this.connection = connection;
        timeout = options.CommandTimeout;
        pipe = PipeReader.Create(connection.Stream, new StreamPipeReaderOptions(leaveOpen: true));
        reader = new(pipe, options.Limits) { RejectPush = true };
    }

    public static async Task<ValkeyClient> ConnectAsync(ValkeyClientOptions options, CancellationToken ct = default)
    {
        var connection = await ValkeyTransport.ConnectAsync(options, ct);
        try { return new(connection, options); }
        catch { connection.Dispose(); throw; }
    }

    public Task<Resp3Value> ExecuteAsync(IEnumerable<string> command, CancellationToken ct = default) =>
        ExecuteAsync(Resp3Codec.Arguments(command), ct);

    public async Task<Resp3Value> ExecuteAsync(IReadOnlyList<ReadOnlyMemory<byte>> command, CancellationToken ct = default)
    {
        if (Interlocked.Exchange(ref busy, 1) != 0) throw new InvalidOperationException("Command in progress");
        Resp3Value result;
        bool writeStarted = false;
        try
        {
            ObjectDisposedException.ThrowIf(disposed != 0, this);
            using var deadline = ValkeyTransport.Deadline(timeout, ct);
            deadline.Token.ThrowIfCancellationRequested();
            // Even a faulted write may have delivered part or all of the frame.
            await Resp3Writer.WriteFrameAsync(connection.Stream, command, deadline.Token, () => writeStarted = true);
            await connection.Stream.FlushAsync(deadline.Token);
            result = await reader.ReadAsync(deadline.Token);
            if (pipe.TryRead(out var extra))
            {
                bool unexpected = !extra.Buffer.IsEmpty;
                pipe.AdvanceTo(extra.Buffer.Start);
                if (unexpected) throw new Resp3ProtocolException("Unexpected data after single reply");
            }
        }
        catch (Exception e)
        {
            Dispose();
            if (writeStarted)
                throw new AmbiguousCommandOutcomeException(e);
            throw;
        }
        finally
        {
            Volatile.Write(ref busy, 0);
        }

        if (result.Unwrap() is Resp3Value.SimpleError or Resp3Value.BlobError)
            throw new Resp3ServerException(result);
        return result;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0) return;
        connection.Dispose();
        pipe.Complete();
    }

    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }
}
