using System.Text;
using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Meta;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

// Own the certificates only until the last concurrent probe has completed.
internal sealed class DesiredArtifacts(WorkloadTarget target, string clusterDomain) : IDisposable
{
    private ValkeyTlsPem? bundle;
    private RemoteCertificateInfo? Leaf => bundle?.Leaf;
    private readonly Dictionary<MemberTier, string> hashes = [];
    private readonly List<string> issues = [];
    private IReadOnlyList<ObservedUser> users = [];
    private V1Secret? acl;
    private V1Secret? tls;
    private TlsSecretIssue? tlsIssue;
    private string? dataAcl;
    private string? voterAcl;
    private bool dataConfigDrifted;
    private ObservedServiceSelectors? serviceSelectors;
    internal InternalCredentialBundle? Credentials { get; private set; }
    internal bool CanProbe => Credentials != null && (!target.Tls.Enabled || bundle != null);
    internal string? StaticHash(MemberTier tier) => hashes.GetValueOrDefault(tier);
    internal ValkeyTlsOptions? TlsOptions(string host) => bundle?.Options(host);

    internal ObservedArtifacts Snapshot => new(acl?.Metadata.ResourceVersion, tls?.Metadata.ResourceVersion,
        Leaf == null ? new Observation<CertificateIdentity>.Unknown(target.Tls.Enabled ? "Missing TLS leaf" : "TLS disabled")
            : new Observation<CertificateIdentity>.Known(new(Leaf.SerialNumber, Leaf.Sha256Fingerprint)),
        users, issues.ToArray().AsReadOnly())
    { TlsIssue = tlsIssue, DataConfigDrifted = dataConfigDrifted, ServiceSelectors = serviceSelectors };

    internal async Task ReadAsync(IReader reader, CancellationToken ct)
    {
        async Task<IDictionary<string, string>?> Selector(string name)
        {
            try { return (await reader.GetAsync<V1Service>(new(target.Namespace, name), ct)).Spec?.Selector; }
            catch (Exception e) when (KubeErrorHelper.IsNotFound(e)) { return null; }
        }

        static bool Matches(IDictionary<string, string>? actual, IDictionary<string, string> expected) =>
            actual?.Count == expected.Count && expected.All(pair => actual.TryGetValue(pair.Key, out var value) && value == pair.Value);

        var client = ServiceBuilder.Build(target).Single(s => s.Name == target.Names.Client);
        var read = await Selector(target.Names.Read);
        serviceSelectors = new(Matches(await Selector(target.Names.Client), client.Spec!.Selector!),
            Matches(read, ServiceBuilder.ReadSelector(target, MemberRole.Reader)) ? MemberRole.Reader :
            Matches(read, ServiceBuilder.ReadSelector(target, MemberRole.Replica)) ? MemberRole.Replica : null);

        var secrets = new Dictionary<string, V1Secret?>();
        async Task<V1Secret?> ReadSecret(string name)
        {
            if (secrets.TryGetValue(name, out var secret)) return secret;
            try { secret = await reader.GetAsync<V1Secret>(new(target.Namespace, name), ct); }
            catch (Exception e) when (KubeErrorHelper.GetStatusCode(e) is System.Net.HttpStatusCode.Forbidden or System.Net.HttpStatusCode.NotFound)
            {
                secret = null;
            }
            return secrets[name] = secret;
        }

        if (target.Tls.Enabled)
        {
            tls = await ReadSecret(target.TlsSecret);
            (bundle, tlsIssue) = TlsSecretValidation.Read(target, tls, clusterDomain, DateTimeOffset.UtcNow);
            if (tlsIssue != null) issues.Add(tlsIssue.Message);
        }

        var selection = await AclUserSelection.ReadAsync(reader, target, ct);
        // Artifact issues degrade the whole topology. Keep application failures on individual users.
        users = selection.Observed;

        acl = await ReadSecret(target.Names.Acl);
        if (acl == null)
        {
            issues.Add($"Secret {target.Names.Acl} unavailable");
            return;
        }
        if (acl.Metadata.Labels?.TryGetValue(WorkloadLabels.TargetUid, out var owner) == true && owner != target.Uid)
        {
            issues.Add("Foreign internal ACL Secret");
            return;
        }
        try
        {
            Credentials = InternalCredentialBundle.FromSecret(acl);
            foreach (var tier in new[] { MemberTier.Core, MemberTier.Reader })
            {
                var rendered = target.Cluster is { } cluster
                    ? ValkeyConfigRenderer.RenderCluster(cluster, tier, Credentials)
                    : ValkeyConfigRenderer.RenderSentinelData(target.Sentinel!, tier, Credentials);
                hashes[tier] = rendered.StaticHash;
                if (acl.Data.TryGetValue(PodBuilder.DataConfig(tier), out var file) &&
                    Encoding.UTF8.GetString(file) != rendered.Text) dataConfigDrifted = true;
            }
            if (target.Sentinel != null)
            {
                hashes[MemberTier.Sentinel] = ValkeyConfigRenderer.RenderSentinelManaged(target.Sentinel).StaticHash;
                voterAcl = ValkeyAclRenderer.RenderSentinel(Credentials, target.Metrics.Enabled);
            }
            dataAcl = ValkeyAclRenderer.RenderData(Credentials, !target.Names.IsCluster, target.Metrics.Enabled, selection.Applications);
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
        if (expected == null || acl?.Data?.TryGetValue(key, out var bytes) != true ||
            Encoding.UTF8.GetString(bytes!) != expected) return true;

        // ACL GETUSER splits the rendered line into independent permission fields.
        // Commands are ordered (later grants and denials override earlier ones).
        var lines = expected.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        if (lines.Length != readings.Users.Count) return true;
        foreach (var line in lines)
        {
            var parts = line.Split(' ');
            if (!readings.Users.TryGetValue(parts[1], out var live) || live == null ||
                live.Enabled != (parts[2] == "on") || !live.Flags.Contains(parts[2]) ||
                live.Flags.Any(flag => flag != parts[2] && flag != "sanitize-payload") ||
                live.Selectors.Count != 0 || !PermissionsMatch(parts, live)) return true;
            var passwords = parts.Where(p => p.StartsWith('#')).Select(p => p[1..]);
            if (!passwords.ToHashSet(StringComparer.OrdinalIgnoreCase).SetEquals(live.PasswordHashes)) return true;
        }
        return false;
    }

    private static bool PermissionsMatch(string[] parts, AclUserInfo live)
    {
        var commands = new List<string>();
        var keys = new HashSet<string>(StringComparer.Ordinal);
        var channels = new HashSet<string>(StringComparer.Ordinal);
        foreach (var token in parts.Skip(3))
        {
            switch (token.ToLowerInvariant())
            {
                case "~*":
                case "allkeys": keys.Clear(); keys.Add("~*"); break;
                case "&*":
                case "allchannels": channels.Clear(); channels.Add("&*"); break;
                case "resetkeys": keys.Clear(); break;
                case "resetchannels": channels.Clear(); break;
                case "nocommands":
                case "-@all": commands.Clear(); commands.Add("-@all"); break;
                default:
                    if (token.StartsWith('~') || token.StartsWith('%')) AddKey(keys, token);
                    else if (token.StartsWith('&')) channels.Add(token);
                    else if (token.StartsWith('+') || token.StartsWith('-'))
                    {
                        // Valkey retains only the last rule for an individual command.
                        var command = token[1..];
                        commands.RemoveAll(c => c[1..].Equals(command, StringComparison.OrdinalIgnoreCase) ||
                            c[1..].StartsWith(command + "|", StringComparison.OrdinalIgnoreCase));
                        commands.Add(token);
                    }
                    break;
            }
        }
        return string.Join(' ', commands).Equals(live.Commands, StringComparison.OrdinalIgnoreCase) &&
            keys.SetEquals(live.Keys.Split(' ', StringSplitOptions.RemoveEmptyEntries)) &&
            channels.SetEquals(live.Channels.Split(' ', StringSplitOptions.RemoveEmptyEntries));
    }

    // GETUSER combines read and write rules for the same case-sensitive pattern.
    private static void AddKey(HashSet<string> keys, string token)
    {
        var separator = token.IndexOf('~');
        if (separator < 0) return;
        var pattern = token[separator..];
        if (keys.Contains(pattern)) return;
        var access = token[..separator].ToUpperInvariant();
        if (access == "%R" && !keys.Contains("%W" + pattern) ||
            access == "%W" && !keys.Contains("%R" + pattern))
        {
            keys.Add(access + pattern);
            return;
        }
        keys.Remove("%R" + pattern);
        keys.Remove("%W" + pattern);
        keys.Add(pattern);
    }

    internal TlsRotationStatus Rotation(NodeReadings readings)
    {
        if (!target.Tls.Enabled) return TlsRotationStatus.Disabled;
        if (Leaf == null || readings.PeerIdentity is not { } remote) return TlsRotationStatus.Unknown;
        bool Matches(string serial) => serial.TrimStart('0').Equals(Leaf.SerialNumber.TrimStart('0'), StringComparison.OrdinalIgnoreCase);
        if (Matches(remote.SerialNumber) && remote.Sha256Fingerprint == Leaf.Sha256Fingerprint &&
            (readings.Tls?.ServerSerial is not { } serial || Matches(serial))) return TlsRotationStatus.Converged;
        // Only a valid replacement can start the reload timer and eventually trigger a restart.
        return tlsIssue == null ? TlsRotationStatus.PendingReload : TlsRotationStatus.Unknown;
    }

    public void Dispose() => bundle?.Dispose();
}
