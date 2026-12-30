using System.Security.Cryptography;
using System.Text;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;

namespace ValkeyCube.Workloads;

public static class InternalUsers
{
    public const string Operator = "valkey-cube-operator";
    public const string Replication = "valkey-cube-repl";
    public const string SentinelAuth = "valkey-cube-sentinel-auth";
    public const string SentinelPeer = "valkey-cube-sentinel-peer";
    public const string Exporter = "valkey-cube-exporter";
    public const string Backup = "valkey-cube-backup";
    public const string Probe = "valkey-cube-probe";
}

public sealed record InternalCredentialBundle(
    string OperatorPrimaryPassword, string ReplicationPassword, string SentinelDataAuthPassword,
    string SentinelPeerPassword, string ExporterPassword, string BackupPassword, string ProbePassword,
    string? OperatorSecondaryPassword = null)
{
    private const string SecondaryKey = InternalUsers.Operator + "-secondary";
    public override string ToString() => nameof(InternalCredentialBundle);

    public static string GeneratePassword() => Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(32));

    // Fixed key order also permits reproducible tests with an explicit source.
    public static InternalCredentialBundle Generate(Func<string>? passwordSource = null)
    {
        var next = passwordSource ?? GeneratePassword;
        return new(next(), next(), next(), next(), next(), next(), next());
    }

    public Dictionary<string, byte[]> ToSecretData()
    {
        Dictionary<string, byte[]> data = new()
        {
            [InternalUsers.Operator] = Encoding.UTF8.GetBytes(OperatorPrimaryPassword),
            [InternalUsers.Replication] = Encoding.UTF8.GetBytes(ReplicationPassword),
            [InternalUsers.SentinelAuth] = Encoding.UTF8.GetBytes(SentinelDataAuthPassword),
            [InternalUsers.SentinelPeer] = Encoding.UTF8.GetBytes(SentinelPeerPassword),
            [InternalUsers.Exporter] = Encoding.UTF8.GetBytes(ExporterPassword),
            [InternalUsers.Backup] = Encoding.UTF8.GetBytes(BackupPassword),
            [InternalUsers.Probe] = Encoding.UTF8.GetBytes(ProbePassword)
        };
        if (OperatorSecondaryPassword != null) data[SecondaryKey] = Encoding.UTF8.GetBytes(OperatorSecondaryPassword);
        return data;
    }

    public static InternalCredentialBundle FromSecret(V1Secret secret)
    {
        var utf8 = new UTF8Encoding(false, true);
        string Read(string key) => secret.Data != null && secret.Data.TryGetValue(key, out var bytes) && bytes.Length > 0
            ? utf8.GetString(bytes) : throw new InvalidOperationException($"Missing credential {key}");
        return new(Read(InternalUsers.Operator), Read(InternalUsers.Replication), Read(InternalUsers.SentinelAuth),
            Read(InternalUsers.SentinelPeer), Read(InternalUsers.Exporter), Read(InternalUsers.Backup), Read(InternalUsers.Probe),
            secret.Data?.ContainsKey(SecondaryKey) == true ? Read(SecondaryKey) : null);
    }
}

public sealed record ApplicationUser(ValkeyUserSpec Spec, string Password)
{
    public override string ToString() => Spec.Username;
}

public static class ValkeyAclRenderer
{
    private const string ReplicationRules = "-@all +psync +replconf +ping +hello +client|setname";
    private const string SentinelAuthRules = "&__sentinel__:hello -@all +ping +hello +info +role +replicaof +slaveof +failover +client|pause +client|unpause +client|setname +client|kill +config|rewrite +publish +subscribe +unsubscribe +psubscribe +punsubscribe +script|kill";
    private const string ExporterRules = "-@all +ping +hello +client|setname +info +config|get +cluster|info +cluster|nodes +cluster|shards +cluster|slots +dbsize +slowlog|len +slowlog|get +commandlog|len +commandlog|get +latency|latest +memory|stats +role";

    private static string Hash(string password)
    {
        ArgumentException.ThrowIfNullOrEmpty(password);
        return "#" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(password)));
    }

    private static StringBuilder Start(InternalCredentialBundle credentials)
    {
        var result = new StringBuilder("user default off sanitize-payload -@all\n");
        result.Append($"user {InternalUsers.Operator} on {Hash(credentials.OperatorPrimaryPassword)}");
        if (credentials.OperatorSecondaryPassword is { } secondary) result.Append($" {Hash(secondary)}");
        return result.Append(" ~* &* +@all\n");
    }

    public static string RenderData(InternalCredentialBundle credentials, bool isSentinelDataNode, bool metricsEnabled,
        IEnumerable<ApplicationUser>? users = null)
    {
        var result = Start(credentials);
        result.Append($"user {InternalUsers.Replication} on {Hash(credentials.ReplicationPassword)} {ReplicationRules}\n");
        result.Append($"user {InternalUsers.Backup} on {Hash(credentials.BackupPassword)} {ReplicationRules}\n");
        result.Append($"user {InternalUsers.Probe} on {Hash(credentials.ProbePassword)} -@all +ping +hello\n");
        if (isSentinelDataNode)
            result.Append($"user {InternalUsers.SentinelAuth} on {Hash(credentials.SentinelDataAuthPassword)} {SentinelAuthRules}\n");
        if (metricsEnabled)
            result.Append($"user {InternalUsers.Exporter} on {Hash(credentials.ExporterPassword)} {ExporterRules}\n");

        string? previous = null;
        foreach (var (spec, password) in (users ?? []).OrderBy(u => u.Spec.Username, StringComparer.Ordinal))
        {
            Validate(spec);
            if (previous == spec.Username) throw new ArgumentException("Duplicate application username");
            previous = spec.Username;
            result.Append($"user {spec.Username} {(spec.Enabled ? "on" : "off")} {Hash(password)} resetkeys resetchannels -@all ");
            result.AppendJoin(' ', spec.AclRules).Append(" -@admin -@dangerous\n");
        }
        return result.ToString();
    }

    public static string RenderSentinel(InternalCredentialBundle credentials, bool metricsEnabled)
    {
        var result = Start(credentials);
        result.Append($"user {InternalUsers.SentinelPeer} on {Hash(credentials.SentinelPeerPassword)} ~* &* -@all +sentinel +ping +hello +info +publish +subscribe +unsubscribe +psubscribe +punsubscribe +client|setname\n");
        result.Append($"user {InternalUsers.Probe} on {Hash(credentials.ProbePassword)} -@all +ping +hello\n");
        if (metricsEnabled)
            result.Append($"user {InternalUsers.Exporter} on {Hash(credentials.ExporterPassword)} -@all +ping +hello +info +sentinel +role +client|setname\n");
        return result.ToString();
    }

    private static void Validate(ValkeyUserSpec user)
    {
        if (string.IsNullOrEmpty(user.Username) || user.Username.Length > 64 ||
            user.Username.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not ('.' or '_' or '-')) ||
            user.Username.StartsWith("valkey-cube-", StringComparison.OrdinalIgnoreCase) ||
            user.Username.ToLowerInvariant() is "default" or "operator" or "admin" or "replication" or "repl" or "sentinel"
                or "sentinel-user" or "sentinel-peer" or "exporter" or "backup" or "restore" or "recovery" or "probe" ||
            user.AclRules is not { Count: > 0 })
            throw new ArgumentException("Invalid application username or missing rules");

        foreach (var token in user.AclRules)
        {
            if (string.IsNullOrEmpty(token) || token.Any(c => char.IsControl(c) || char.IsWhiteSpace(c) || c is '(' or ')' or '"' or '\'' or '\\') ||
                token[0] is '>' or '<' or '#' or '!')
                throw new ArgumentException("Unsafe ACL token");
            var rule = token.ToLowerInvariant();
            if (rule is "+client" or "+client|kill" or "+client|pause" or "+client|unpause" ||
                rule.Split('|')[0] is "+@all" or "+@admin" or "+@dangerous" or "+@module" or "+@slow" or
                "+acl" or "+config" or "+cluster" or "+sentinel" or "+module" or "+shutdown" or "+debug" or
                "+replicaof" or "+slaveof" or "+failover" or "+migrate" or "+psync" or "+sync" or "+replconf" or
                "+bgsave" or "+bgrewriteaof" or "+save" or "+flushall" or "+flushdb" or "+swapdb" or
                "allcommands" or "clearselectors" or "resetpass" or "nopass" or "reset" or "on" or "off")
                throw new ArgumentException("Forbidden application ACL rule");
        }
    }
}
