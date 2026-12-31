using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace ValkeyCube.Protocol;

public enum TlsPemPart { Ca, Certificate, Key }

public sealed class InvalidTlsPemException(TlsPemPart part, Exception cause)
    : CryptographicException($"Invalid TLS PEM ({part})", cause)
{
    public TlsPemPart Part { get; } = part;
}

/// <summary>Owns the certificates borrowed by all clients created for one observation pass.</summary>
public sealed class ValkeyTlsPem : IDisposable
{
    private readonly X509Certificate2Collection anchors = [];
    private readonly X509Certificate2Collection certificates = [];
    private readonly X509Certificate2? client;
    public RemoteCertificateInfo Leaf { get; }

    public ValkeyTlsPem(string caPem, string certificatePem, string? clientKeyPem = null,
        bool presentClientCertificate = true)
    {
        if (string.IsNullOrWhiteSpace(caPem)) throw new CryptographicException("Missing CA certificate");
        var part = TlsPemPart.Ca;
        try
        {
            anchors.ImportFromPem(caPem);
            if (anchors.Count == 0) throw new CryptographicException("Missing CA certificate");
            part = TlsPemPart.Certificate;
            certificates.ImportFromPem(certificatePem);
            if (certificates.Count == 0) throw new CryptographicException("Missing leaf certificate");
            Leaf = new(certificates[0]);
            part = TlsPemPart.Key;
            if (clientKeyPem != null)
            {
                var identity = X509Certificate2.CreateFromPem(certificatePem, clientKeyPem);
                if (presentClientCertificate) client = identity;
                else identity.Dispose();
            }
        }
        catch (Exception e)
        {
            Dispose();
            if (e is CryptographicException or ArgumentException or InvalidOperationException)
                throw new InvalidTlsPemException(part, e);
            throw;
        }
    }

    internal static X509ChainPolicy ServerPolicy(IEnumerable<X509Certificate2> roots)
    {
        var policy = new X509ChainPolicy
        {
            TrustMode = X509ChainTrustMode.CustomRootTrust,
            ApplicationPolicy = { new Oid("1.3.6.1.5.5.7.3.1") },
            DisableCertificateDownloads = true,
            RevocationMode = X509RevocationMode.NoCheck
        };
        policy.CustomTrustStore.AddRange(roots.ToArray());
        return policy;
    }

    public bool IsTrustedServer(DateTimeOffset at)
    {
        using var chain = new X509Chain { ChainPolicy = ServerPolicy(anchors) };
        chain.ChainPolicy.VerificationTime = at.UtcDateTime;
        // The server PEM can supply intermediates, never additional trust anchors.
        chain.ChainPolicy.ExtraStore.AddRange(certificates);
        return chain.Build(certificates[0]) && chain.ChainElements[^1].Certificate.Extensions
            .OfType<X509BasicConstraintsExtension>().Any(e => e.CertificateAuthority);
    }

    internal static bool MatchesServerName(X509Certificate2 certificate, string host) =>
        certificate.MatchesHostname(host, allowCommonName: false);

    public bool MatchesServerName(string host) => MatchesServerName(certificates[0], host);

    public ValkeyTlsOptions Options(string host) =>
        new(host, anchors.ToArray(), client, AllowTlsResume: false);

    public void Dispose()
    {
        client?.Dispose();
        foreach (var certificate in certificates) certificate.Dispose();
        foreach (var anchor in anchors) anchor.Dispose();
    }
}
