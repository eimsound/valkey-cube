using System.Net;
using System.Security.Cryptography;
using System.Text;
using ValkeyCube.Api.V1alpha1;

namespace ValkeyCube.Workloads;

public sealed record ManagedConfig(string Text, string StaticHash)
{
    public override string ToString() => StaticHash;
}

public static class ValkeyConfigRenderer
{
    public const int DataPort = 6379;
    public const int ClusterBusPort = 16379;
    public const int SentinelPort = 26379;

    public static ManagedConfig RenderCluster(ValkeyClusterSpec spec, MemberTier tier, InternalCredentialBundle credentials) =>
        Data(true, tier, spec.Tls, spec.Persistence, spec.Config, credentials);

    public static ManagedConfig RenderSentinelData(ValkeySentinelSpec spec, MemberTier tier, InternalCredentialBundle credentials) =>
        Data(false, tier, spec.Tls, spec.Persistence, spec.Config, credentials);

    private static ManagedConfig Data(bool cluster, MemberTier tier, ValkeyTlsSpec tls, ValkeyPersistenceSpec persistence,
        Dictionary<string, string>? config, InternalCredentialBundle credentials)
    {
        if (tier is not (MemberTier.Core or MemberTier.Reader)) throw new ArgumentOutOfRangeException(nameof(tier));
        var lines = Network(tls, DataPort, cluster);
        lines.Add($"cluster-enabled {YesNo(cluster)}");
        lines.Add("dir /data");
        lines.Add("aclfile /etc/valkey-acl/users.acl");
        if (cluster)
        {
            lines.Add("cluster-config-file /data/nodes.conf");
            lines.Add("cluster-allow-replica-migration no");
            if (tier == MemberTier.Reader) lines.Add("cluster-replica-no-failover yes");
        }
        else lines.Add(tier == MemberTier.Reader ? "replica-priority 0" : "replica-priority 100");

        var fixedLines = new List<string>(lines);
        if (tls.Enabled) lines.Add($"tls-auto-reload-interval {tls.AutoReloadIntervalSeconds}");
        lines.Add($"masteruser {InternalUsers.Replication}");
        lines.Add($"masterauth {Password(credentials.ReplicationPassword)}");
        if (persistence.AppendFsync is not ("always" or "everysec" or "no"))
            throw new ArgumentException("Invalid appendfsync");
        lines.Add($"appendonly {YesNo(persistence.AppendOnly)}");
        lines.Add("appenddirname \"appendonlydir\"");
        lines.Add($"appendfsync {persistence.AppendFsync}");
        lines.Add("save \"\"");
        foreach (var schedule in persistence.SaveSchedules ?? [])
        {
            var parts = schedule.Split(' ', StringSplitOptions.RemoveEmptyEntries);
            if (parts.Length != 2 || parts.Any(p => !p.All(char.IsAsciiDigit) || !long.TryParse(p, out var n) || n <= 0))
                throw new ArgumentException("Expected positive seconds and changes");
            lines.Add($"save {parts[0]} {parts[1]}");
        }
        return Finish(lines, config, ValkeyConfigSchema.AllowedDataDirectives, fixedLines);
    }

    public static ManagedConfig RenderSentinelManaged(ValkeySentinelSpec spec)
    {
        var lines = Network(spec.Tls, SentinelPort, false);
        lines.Add("aclfile /etc/valkey-acl/sentinel-users.acl");
        if (spec.Tls.Enabled) lines.Add($"tls-auto-reload-interval {spec.Tls.AutoReloadIntervalSeconds}");
        // SENTINEL SET manages monitored-primary settings. Reload the entire voter include on restart.
        var schema = ValkeyConfigSchema.AllowedSentinelDirectives;
        var config = new Dictionary<string, string>(spec.SentinelConfig ?? [], StringComparer.OrdinalIgnoreCase);
        // Override any old value rewritten to sentinel.conf even after removal.
        config.TryAdd("loglevel", schema["loglevel"].DefaultValue92);
        return Finish(lines, config, schema);
    }

    public static string RenderSentinelBootstrap(ValkeySentinelSpec spec, IPAddress initialPrimaryIp, InternalCredentialBundle credentials)
    {
        ArgumentNullException.ThrowIfNull(initialPrimaryIp);
        var name = spec.PrimaryName;
        if (string.IsNullOrEmpty(name) || name.Length > 63 || name.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not ('.' or '_' or '-')))
            throw new ArgumentException("Invalid primary name");
        return $"""
            dir /data
            sentinel resolve-hostnames no
            sentinel announce-hostnames no
            sentinel monitor {name} {initialPrimaryIp} {DataPort} {spec.Quorum}
            sentinel down-after-milliseconds {name} {spec.DownAfterMilliseconds}
            sentinel failover-timeout {name} {spec.FailoverTimeoutMilliseconds}
            sentinel parallel-syncs {name} {spec.ParallelSyncs}
            sentinel auth-user {name} {InternalUsers.SentinelAuth}
            sentinel auth-pass {name} {Password(credentials.SentinelDataAuthPassword)}
            sentinel sentinel-user {InternalUsers.SentinelPeer}
            sentinel sentinel-pass {Password(credentials.SentinelPeerPassword)}

            """;
    }

    private static List<string> Network(ValkeyTlsSpec tls, int port, bool cluster)
    {
        List<string> lines = ["protected-mode yes", "bind 0.0.0.0 -::"];
        if (!tls.Enabled)
        {
            lines.Add($"port {port}");
            lines.Add("tls-port 0");
            return lines;
        }
        lines.Add("port 0");
        lines.Add($"tls-port {port}");
        if (cluster) lines.Add("tls-cluster yes");
        lines.AddRange([
            "tls-replication yes",
            "tls-cert-file /etc/valkey-tls/tls.crt",
            "tls-key-file /etc/valkey-tls/tls.key",
            "tls-ca-cert-file /etc/valkey-tls/ca.crt",
            "tls-client-cert-file /etc/valkey-tls/tls.crt",
            "tls-client-key-file /etc/valkey-tls/tls.key",
            $"tls-auth-clients {YesNo(tls.RequireClientAuth)}"
        ]);
        return lines;
    }

    private static ManagedConfig Finish(List<string> lines, Dictionary<string, string>? overrides,
        IReadOnlyDictionary<string, ValkeyConfigDirectiveRule> schema, List<string>? fixedLines = null)
    {
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (key, value) in (overrides ?? []).OrderBy(p => p.Key, StringComparer.OrdinalIgnoreCase))
        {
            if (!schema.TryGetValue(key, out var rule) || !seen.Add(rule.CanonicalName) ||
                rule.MergeKind is not (ValkeyConfigMergeKind.StaticScalar or ValkeyConfigMergeKind.DynamicScalar))
                throw new ArgumentException($"Unsupported or duplicate directive: {key}");
            var line = $"{rule.Name} {Quote(value)}";
            lines.Add(line);
            if (rule.MergeKind == ValkeyConfigMergeKind.StaticScalar) fixedLines?.Add(line);
        }
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('\n', fixedLines ?? lines)));
        return new(string.Join('\n', lines) + "\n", Convert.ToHexStringLower(hash));
    }

    internal static string YesNo(bool enabled) => enabled ? "yes" : "no";
    private static string Password(string value)
    {
        ArgumentException.ThrowIfNullOrEmpty(value);
        return Quote(value);
    }

    private static string Quote(string value)
    {
        if (value == null || ValkeyConfigSchema.ContainsControlCharacters(value) || value.Any(char.IsControl))
            throw new ArgumentException("Invalid configuration value");
        if (value.Length > 0 && value.All(c => char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.')) return value;
        return "\"" + value.Replace("\\", "\\\\").Replace("\"", "\\\"") + "\"";
    }
}
