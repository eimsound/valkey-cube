using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Meta;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

// Own the certificates only until the last concurrent probe has completed.
internal sealed class DesiredArtifacts(WorkloadTarget target) : IDisposable
{
    private readonly X509Certificate2Collection anchors = [];
    private X509Certificate2? leaf;
    private readonly Dictionary<MemberTier, string> hashes = [];
    private readonly List<string> issues = [];
    private readonly List<ObservedUser> users = [];
    private V1Secret? acl;
    private V1Secret? tls;
    private string? dataAcl;
    private string? voterAcl;
    private bool incomplete;
    internal InternalCredentialBundle? Credentials { get; private set; }
    internal bool CanProbe => Credentials != null && (!target.Tls.Enabled ||
        (anchors.Count > 0 && leaf != null && (!target.Tls.RequireClientAuth || leaf.HasPrivateKey)));
    internal string? StaticHash(MemberTier tier) => hashes.GetValueOrDefault(tier);
    internal ValkeyTlsOptions? TlsOptions(string host) => target.Tls.Enabled
        ? new(host, anchors.ToArray(), leaf?.HasPrivateKey == true ? leaf : null, AllowTlsResume: false) : null;

    internal ObservedArtifacts Snapshot => new(acl?.Metadata.ResourceVersion, tls?.Metadata.ResourceVersion,
        leaf == null ? new Observation<CertificateIdentity>.Unknown(target.Tls.Enabled ? "Missing TLS leaf" : "TLS disabled")
            : new Observation<CertificateIdentity>.Known(new(leaf.SerialNumber, leaf.GetCertHashString(HashAlgorithmName.SHA256))),
        users.ToArray().AsReadOnly(), issues.ToArray().AsReadOnly());

    internal async Task ReadAsync(IReader reader, CancellationToken ct)
    {
        var secrets = new Dictionary<string, V1Secret?>();
        async Task<V1Secret?> ReadSecret(string name)
        {
            if (secrets.TryGetValue(name, out var secret)) return secret;
            try { secret = await reader.GetAsync<V1Secret>(new(target.Namespace, name), ct); }
            catch (Exception e) when (KubeErrorHelper.GetStatusCode(e) is System.Net.HttpStatusCode.Forbidden or System.Net.HttpStatusCode.NotFound)
            {
                issues.Add($"Secret {name} unavailable");
            }
            return secrets[name] = secret;
        }

        if (target.Tls.Enabled)
        {
            tls = await ReadSecret(target.TlsSecret);
            if (tls != null)
            {
                string Pem(string key) => tls.Data?.TryGetValue(key, out var bytes) == true
                    ? Encoding.UTF8.GetString(bytes) : throw new InvalidOperationException();
                try
                {
                    var cert = Pem("tls.crt");
                    leaf = target.Tls.RequireClientAuth ? X509Certificate2.CreateFromPem(cert, Pem("tls.key"))
                        : X509Certificate2.CreateFromPem(cert);
                    anchors.ImportFromPem(Pem("ca.crt"));
                    if (anchors.Count == 0) throw new InvalidOperationException();
                }
                catch (Exception e) when (e is CryptographicException or InvalidOperationException or ArgumentException)
                {
                    issues.Add("Invalid TLS certificate, key or CA bundle");
                }
            }
        }

        var applications = new List<ApplicationUser>();
        var resources = await reader.ListAsync<ValkeyUser>(new() { Namespace = target.Namespace }, ct);
        foreach (var user in resources.Where(u => u.Metadata.DeletionTimestamp == null &&
            u.Spec?.TargetRef.Kind == target.Names.Kind && u.Spec.TargetRef.Name == target.Names.Name)
            .OrderBy(u => u.Metadata.Name, StringComparer.Ordinal))
        {
            var spec = user.Spec!;
            var reference = spec.PasswordSecretRef;
            var secret = await ReadSecret(reference.Name);
            string? password = null;
            if (secret?.Data?.TryGetValue(reference.Key, out var bytes) == true && bytes.Length > 0)
            {
                try { password = new UTF8Encoding(false, true).GetString(bytes); }
                catch (DecoderFallbackException) { }
            }
            users.Add(new(spec.Username, reference.Name, secret?.Metadata.ResourceVersion, password != null));
            if (password == null || user.Status?.TargetUid is { } uid && uid != target.Uid)
            {
                incomplete = true;
                issues.Add($"Cannot resolve ACL for {spec.Username}");
            }
            else applications.Add(new(spec, password));
        }

        acl = await ReadSecret(target.Names.Acl);
        if (acl == null) return;
        if (acl.Metadata.Labels?.TryGetValue(WorkloadLabels.TargetUid, out var owner) == true && owner != target.Uid)
        {
            issues.Add("Foreign internal ACL Secret");
            return;
        }
        try
        {
            Credentials = InternalCredentialBundle.FromSecret(acl);
            foreach (var tier in new[] { MemberTier.Core, MemberTier.Reader })
                hashes[tier] = (target.Cluster is { } cluster
                    ? ValkeyConfigRenderer.RenderCluster(cluster, tier, Credentials)
                    : ValkeyConfigRenderer.RenderSentinelData(target.Sentinel!, tier, Credentials)).StaticHash;
            if (target.Sentinel != null)
            {
                hashes[MemberTier.Sentinel] = ValkeyConfigRenderer.RenderSentinelManaged(target.Sentinel).StaticHash;
                voterAcl = ValkeyAclRenderer.RenderSentinel(Credentials, target.Metrics.Enabled);
            }
            dataAcl = ValkeyAclRenderer.RenderData(Credentials, !target.Names.IsCluster, target.Metrics.Enabled, applications);
        }
        catch (Exception e) when (e is ArgumentException or InvalidOperationException)
        {
            issues.Add("Invalid credentials, ACL or managed configuration");
        }
    }

    internal bool AclDrifted(bool voter, NodeReadings readings)
    {
        var expected = voter ? voterAcl : dataAcl;
        var key = voter ? "sentinel-users.acl" : "users.acl";
        if (expected == null || (!voter && incomplete) || acl?.Data?.TryGetValue(key, out var bytes) != true ||
            Encoding.UTF8.GetString(bytes!) != expected) return true;

        // ACL DIGEST is server-normalized. Compare the projected file plus live identities,
        // enabled flags and password sets instead of hashing the file as if it were canonical.
        var lines = expected.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        if (lines.Length != readings.Users.Count) return true;
        foreach (var line in lines)
        {
            var parts = line.Split(' ');
            if (!readings.Users.TryGetValue(parts[1], out var live) || live == null ||
                live.Enabled != (parts[2] == "on") || live.Flags.Contains("nopass")) return true;
            var passwords = parts.Where(p => p.StartsWith('#')).Select(p => p[1..]);
            if (!passwords.ToHashSet(StringComparer.OrdinalIgnoreCase).SetEquals(live.PasswordHashes)) return true;
        }
        return false;
    }

    internal TlsRotationStatus Rotation(NodeReadings readings)
    {
        if (!target.Tls.Enabled) return TlsRotationStatus.Disabled;
        if (leaf == null || readings.PeerIdentity is not { } remote) return TlsRotationStatus.Unknown;
        bool Matches(string serial) => serial.TrimStart('0').Equals(leaf.SerialNumber.TrimStart('0'), StringComparison.OrdinalIgnoreCase);
        return Matches(remote.SerialNumber) && remote.Sha256Fingerprint == leaf.GetCertHashString(HashAlgorithmName.SHA256)
            && (readings.Tls?.ServerSerial is not { } serial || Matches(serial))
            ? TlsRotationStatus.Converged : TlsRotationStatus.PendingReload;
    }

    public void Dispose()
    {
        leaf?.Dispose();
        foreach (var anchor in anchors) anchor.Dispose();
    }
}
