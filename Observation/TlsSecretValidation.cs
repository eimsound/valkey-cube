using System.Security.Cryptography;
using System.Text;
using k8s.Models;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using static ValkeyCube.Observation.TlsSecretProblem;

namespace ValkeyCube.Observation;

internal static class TlsSecretValidation
{
    // A usable probe identity and valid server assets are independent during rotation.
    internal static (ValkeyTlsPem? Bundle, TlsSecretIssue? Issue) Read(WorkloadTarget target,
        V1Secret? secret, string clusterDomain, DateTimeOffset now)
    {
        TlsSecretIssue Issue(TlsSecretProblem reason, string detail) => new(reason, $"TLS Secret {target.TlsSecret} {detail}");
        if (secret == null) return (null, Issue(TlsSecretUnavailable, "is unavailable"));

        string? Pem(string key) => secret.Data?.TryGetValue(key, out var bytes) == true && bytes is { Length: > 0 }
            ? Encoding.UTF8.GetString(bytes) : null;
        var ca = Pem("ca.crt");
        if (string.IsNullOrWhiteSpace(ca)) return (null, Issue(InvalidTlsCa, "lacks ca.crt"));
        if (Pem("tls.crt") is not { } certificate) return (null, Issue(InvalidTlsCertificate, "lacks tls.crt"));

        var key = Pem("tls.key");
        var mutual = target.Tls.RequireClientAuth;
        ValkeyTlsPem? bundle = null;
        try
        {
            if (key == null)
                return (mutual ? null : new(ca, certificate), Issue(InvalidTlsKey, "lacks tls.key"));
            bundle = new(ca, certificate, key, presentClientCertificate: mutual);
            if (now < bundle.Leaf.NotBefore)
                return (bundle, Issue(TlsCertificateNotYetValid, "contains a tls.crt that is not yet valid"));
            if (now > bundle.Leaf.NotAfter)
                return (bundle, Issue(TlsCertificateExpired, "contains an expired tls.crt"));
            if (!bundle.IsTrustedServer(now))
                return (bundle, Issue(InvalidTlsCa, "has no valid server certificate chain from tls.crt to ca.crt"));

            // Require one usable address per client Service. Pod names are verified by the live handshake.
            foreach (var service in ServiceBuilder.Build(target).Where(s => s.Spec!.ClusterIP != "None"))
            {
                var names = WorkloadNaming.ServiceDnsNames(service.Name!, target.Namespace, clusterDomain);
                if (!names.Append($"{service.Name}.{target.Namespace}").Any(bundle.MatchesServerName))
                    return (bundle, Issue(TlsServiceSanMismatch, $"tls.crt lacks a DNS SAN for Service {service.Name}"));
            }
            return (bundle, null);
        }
        catch (InvalidTlsPemException e) when (e.Part == TlsPemPart.Key)
        {
            // Parsing reached the key, so the public certificates can still authenticate a server-only probe.
            return (mutual ? null : new(ca, certificate), Issue(InvalidTlsKey, "requires a usable tls.key matching tls.crt"));
        }
        catch (InvalidTlsPemException e) when (e.Part == TlsPemPart.Ca)
        {
            return (null, Issue(InvalidTlsCa, "contains malformed ca.crt"));
        }
        catch (Exception e) when (e is CryptographicException or ArgumentException or InvalidOperationException)
        {
            bundle?.Dispose();
            return (null, Issue(InvalidTlsCertificate, "contains malformed tls.crt"));
        }
    }
}
