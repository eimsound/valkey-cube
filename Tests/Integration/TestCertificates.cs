using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using k8s.Models;

namespace ValkeyCube.Tests.Integration;

internal sealed class TestCertificates : IDisposable
{
    internal X509Certificate2 Root { get; }
    internal X509Certificate2 Leaf { get; }

    internal TestCertificates()
    {
        var now = DateTimeOffset.UtcNow;
        using var ca = RSA.Create(2048);
        var issuer = new CertificateRequest("CN=Integration CA", ca, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        issuer.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        Root = issuer.CreateSelfSigned(now.AddMinutes(-5), now.AddDays(2));
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=db", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var san = new SubjectAlternativeNameBuilder();
        san.AddIpAddress(IPAddress.Loopback);
        san.AddDnsName("*.db-vks-peers.ns.svc.cluster.local");
        san.AddDnsName("*.db-vks-sent-hl.ns.svc.cluster.local");
        san.AddDnsName("db-vks-primary");
        san.AddDnsName("db-vks-read");
        san.AddDnsName("db-vks-sentinel");
        request.CertificateExtensions.Add(san.Build());
        using var signed = request.Create(Root, now.AddMinutes(-1), now.AddDays(1), RandomNumberGenerator.GetBytes(16));
        Leaf = signed.CopyWithPrivateKey(key);
    }

    internal V1Secret Secret()
    {
        using var key = Leaf.GetRSAPrivateKey()!;
        return new()
        {
            Metadata = new() { Name = "tls", NamespaceProperty = "ns" },
            Data = new Dictionary<string, byte[]>
            {
                ["ca.crt"] = Encoding.ASCII.GetBytes(Root.ExportCertificatePem()),
                ["tls.crt"] = Encoding.ASCII.GetBytes(Leaf.ExportCertificatePem()),
                ["tls.key"] = Encoding.ASCII.GetBytes(key.ExportPkcs8PrivateKeyPem())
            }
        };
    }

    public void Dispose() { Leaf.Dispose(); Root.Dispose(); }
}
