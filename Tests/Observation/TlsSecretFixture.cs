using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using k8s.Models;
using ValkeyCube.Observation;

namespace ValkeyCube.Tests.Observation;

internal sealed class TlsSecretFixture : IDisposable
{
    internal DateTimeOffset Now { get; } = DateTimeOffset.UtcNow;
    private readonly X509Certificate2 root;

    internal TlsSecretFixture()
    {
        using var key = ECDsa.Create();
        var request = new CertificateRequest("CN=Test root", key, HashAlgorithmName.SHA256);
        request.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(request.PublicKey, false));
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        root = request.CreateSelfSigned(Now.AddDays(-7), Now.AddDays(7));
    }

    internal string Ca => root.ExportCertificatePem();

    internal (V1Secret Secret, CertificateIdentity Identity) Issue(string[] names, bool intermediate = false,
        string commonName = "db")
    {
        using var issuerKey = ECDsa.Create();
        var ca = new CertificateRequest("CN=Issuing CA", issuerKey, HashAlgorithmName.SHA256);
        ca.CertificateExtensions.Add(X509AuthorityKeyIdentifierExtension.CreateFromCertificate(root, true, false));
        ca.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, true, 0, true));
        using var signed = ca.Create(root, Now.AddDays(-3), Now.AddDays(3), RandomNumberGenerator.GetBytes(16));
        using var issuer = signed.CopyWithPrivateKey(issuerKey);
        using var key = ECDsa.Create();
        var request = new CertificateRequest($"CN={commonName}", key, HashAlgorithmName.SHA256);
        if (names.Length > 0)
        {
            var san = new SubjectAlternativeNameBuilder();
            foreach (var name in names) san.AddDnsName(name);
            request.CertificateExtensions.Add(san.Build());
        }
        using var leaf = request.Create(intermediate ? issuer : root, Now.AddDays(-1), Now.AddDays(1),
            RandomNumberGenerator.GetBytes(16));
        var chain = leaf.ExportCertificatePem() + (intermediate ? "\n" + issuer.ExportCertificatePem() : "");
        return (new V1Secret
        {
            Metadata = new() { NamespaceProperty = "ns", Name = "custom-tls" },
            Data = new Dictionary<string, byte[]>
            {
                ["ca.crt"] = Encoding.ASCII.GetBytes(Ca),
                ["tls.crt"] = Encoding.ASCII.GetBytes(chain),
                ["tls.key"] = Encoding.ASCII.GetBytes(key.ExportPkcs8PrivateKeyPem())
            }
        }, new(leaf.SerialNumber, leaf.GetCertHashString(HashAlgorithmName.SHA256)));
    }

    public void Dispose() => root.Dispose();
}
