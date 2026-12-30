using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace ValkeyCube.Protocol;

/// <summary>Owns the certificates borrowed by all clients created for one observation pass.</summary>
public sealed class ValkeyTlsPem : IDisposable
{
    private readonly X509Certificate2Collection anchors = [];
    private readonly X509Certificate2 leaf;
    public RemoteCertificateInfo Leaf { get; }

    public ValkeyTlsPem(string caPem, string certificatePem, string? clientKeyPem = null)
    {
        leaf = clientKeyPem == null ? X509Certificate2.CreateFromPem(certificatePem)
            : X509Certificate2.CreateFromPem(certificatePem, clientKeyPem);
        try
        {
            anchors.ImportFromPem(caPem);
            if (anchors.Count == 0) throw new CryptographicException("Missing CA certificate");
            Leaf = new(leaf);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public ValkeyTlsOptions Options(string host) =>
        new(host, anchors.ToArray(), leaf.HasPrivateKey ? leaf : null, AllowTlsResume: false);

    public void Dispose()
    {
        leaf.Dispose();
        foreach (var anchor in anchors) anchor.Dispose();
    }
}
