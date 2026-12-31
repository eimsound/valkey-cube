using System.Globalization;
using ValkeyCube.Protocol;
using ValkeyCube.Storage;
using static ValkeyCube.Protocol.ValkeyToolContract;

namespace ValkeyCube.Tool;

internal sealed record ManifestOptions(string Path, string BackupUid, string TargetUid,
    string SourceTopology, int ExpectedShardCount);
internal sealed record AuthOptions(string Username, string PasswordFile);
internal sealed record TlsOptions(string Ca, string? Certificate, string? Key, string ServerName);
internal sealed record CaptureOptions(ValkeyEndpoint Endpoint, AuthOptions? Auth, TlsOptions? Tls,
    ReplicationTransferOptions Transfer, string ShardId, IReadOnlyList<SlotRange> Slots, string ObjectKey,
    string RdbPath, ManifestOptions? Manifest);
internal sealed record S3Options(Uri? Endpoint, string Bucket, string Prefix, string Region, bool ForcePathStyle,
    string? CredentialsFile);
internal sealed record UploadOptions(S3Options S3, string ManifestPath, int? PartSize, int? MaxConcurrency, string? ResultPath);
internal sealed record RestoreOptions(S3Options S3, string ShardId, string? ExpectedHash, string RdbPath,
    string DataDirectory, bool AppendOnly);

internal sealed class ToolOptions
{
    private readonly Dictionary<string, string> flags = new(StringComparer.Ordinal);

    public ToolOptions(string[] args)
    {
        for (int i = 1; i < args.Length; i += 2)
        {
            string flag = args[i];
            if (!flag.StartsWith("--", StringComparison.Ordinal) || i + 1 == args.Length)
                throw new ArgumentException($"Expected a flag and value at argument {i}");
            string value = args[i + 1];
            if (value.StartsWith("--", StringComparison.Ordinal) || value == "-h" ||
                (string.IsNullOrWhiteSpace(value) && (flag != SlotsFlag || value.Length != 0)))
                throw new ArgumentException($"Missing value for {flag}");
            if (!flags.TryAdd(flag, value)) throw new ArgumentException($"Duplicate flag {flag}");
        }
        if (Required(VersionFlag) != ContractVersion.ToString(CultureInfo.InvariantCulture))
            throw new ArgumentException($"Require {VersionFlag} {ContractVersion}");
    }

    private string? Optional(string flag) => flags.Remove(flag, out var value) ? value : null;
    private string Required(string flag) => Optional(flag) ?? throw new ArgumentException($"Missing {flag}");

    private T Complete<T>(T options)
    {
        if (flags.Count != 0) throw new ArgumentException($"Unexpected flag {flags.Keys.First()}");
        return options;
    }

    private static long Number(string flag, string value, long min, long max) =>
        long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out long n) && n >= min && n <= max
            ? n : throw new ArgumentException($"Invalid number for {flag}");

    private int? Integer(string flag, int min, int max) =>
        Optional(flag) is { } v ? (int)Number(flag, v, min, max) : null;

    private static bool Boolean(string flag, string value) =>
        bool.TryParse(value, out bool b) ? b : throw new ArgumentException($"Expected true or false for {flag}");

    private static ValkeyEndpoint Endpoint(string value)
    {
        int separator = value.LastIndexOf(':');
        if (separator < 1) throw new ArgumentException($"Expected host:port for {EndpointFlag}");
        string host = value[..separator];
        if (host.StartsWith('[') && host.EndsWith(']') && Uri.CheckHostName(host) == UriHostNameType.IPv6)
            host = host[1..^1];
        else if (Uri.CheckHostName(host) is not (UriHostNameType.IPv4 or UriHostNameType.Dns))
            throw new ArgumentException($"Invalid host for {EndpointFlag}");
        return new(host, (int)Number(EndpointFlag, value[(separator + 1)..], 1, 65535));
    }

    private static IReadOnlyList<SlotRange> ParseSlots(string? value)
    {
        if (string.IsNullOrEmpty(value)) return [];
        List<SlotRange> ranges = [];
        foreach (var part in value.Split(','))
        {
            var pair = part.Split('-');
            if (pair.Length > 2) throw new ArgumentException($"Invalid {SlotsFlag}");
            int start = (int)Number(SlotsFlag, pair[0], 0, ClusterSlotCount - 1);
            ranges.Add(new(start, (int)Number(SlotsFlag, pair[^1], start, ClusterSlotCount - 1)));
        }
        ranges.Sort((a, b) => a.Start.CompareTo(b.Start));
        for (int i = 1; i < ranges.Count; i++)
            if (ranges[i].Start <= ranges[i - 1].End) throw new ArgumentException($"Overlapping {SlotsFlag}");
        return ranges;
    }

    public CaptureOptions Capture()
    {
        var endpoint = Endpoint(Required(EndpointFlag));
        var auth = Optional(UsernameFlag) is { } username ? new AuthOptions(username, Required(PasswordFileFlag)) : null;
        string? ca = Optional(TlsCaFlag), cert = Optional(TlsCertFlag), key = Optional(TlsKeyFlag);
        string? name = Optional(TlsServerNameFlag);
        if ((cert == null) != (key == null) || (ca == null && (cert != null || name != null)))
            throw new ArgumentException($"TLS requires {TlsCaFlag} and paired {TlsCertFlag} and {TlsKeyFlag} for mTLS");
        var tls = ca == null ? null : new TlsOptions(ca, cert, key, name ?? endpoint.Host);
        const int maxSeconds = (int)((uint.MaxValue - 1) / 1000);
        var transfer = new ReplicationTransferOptions(Number(MaxBytesFlag, Required(MaxBytesFlag), 1, long.MaxValue),
            TimeSpan.FromSeconds(Integer(IdleTimeoutSecondsFlag, 1, maxSeconds) ?? 30),
            TimeSpan.FromSeconds(Integer(TotalTimeoutSecondsFlag, 1, maxSeconds) ?? 3600))
        { ValkeyVersion = Optional(ValkeyVersionFlag) ?? SupportedValkeyMinimumVersion };
        string shard = Required(ShardIdFlag);
        string objectKey = Optional(ObjectKeyFlag) ?? $"{shard}.rdb";
        if (objectKey is "." or BackupManifestFileName || objectKey.Contains("..") || objectKey.Contains('/') || objectKey.Contains('\\'))
            throw new ArgumentException($"Invalid {ObjectKeyFlag}");
        string path = Path.GetFullPath(Required(RdbPathFlag));
        var manifest = Optional(ManifestPathFlag) is { } file
            ? new ManifestOptions(Path.GetFullPath(file), Required(BackupUidFlag), Required(TargetUidFlag),
                Required(SourceTopologyFlag), (int)Number(ExpectedShardCountFlag, Required(ExpectedShardCountFlag), 1, int.MaxValue))
            : null;
        if (manifest?.Path == path) throw new ArgumentException($"Require distinct {ManifestPathFlag} and {RdbPathFlag}");
        return Complete(new CaptureOptions(endpoint, auth, tls, transfer, shard, ParseSlots(Optional(SlotsFlag)),
            objectKey, path, manifest));
    }

    private S3Options S3()
    {
        if (!S3Validation.TryEndpoint(Optional(S3EndpointFlag), out var endpoint))
            throw new ArgumentException($"Invalid {S3EndpointFlag}");
        string prefix = Required(S3PrefixFlag).Trim('/');
        if (string.IsNullOrWhiteSpace(prefix) || prefix.Contains('\\') || prefix.Split('/').Any(p => p is "" or "." or ".."))
            throw new ArgumentException($"Invalid {S3PrefixFlag}");
        return new(endpoint, Required(S3BucketFlag), prefix, Optional(S3RegionFlag) ?? "us-east-1",
            Optional(S3ForcePathStyleFlag) is { } force && Boolean(S3ForcePathStyleFlag, force), Optional(S3CredentialsFileFlag));
    }

    public UploadOptions Upload() => Complete(new UploadOptions(S3(), Path.GetFullPath(Required(ManifestPathFlag)),
        Integer(PartSizeFlag, 5 * 1024 * 1024, int.MaxValue), Integer(MaxConcurrencyFlag, 1, 64), Optional(ResultPathFlag)));

    public RestoreOptions Restore()
    {
        var hash = Optional(ExpectedManifestSha256Flag);
        if (hash != null && (hash.Length != 64 || !hash.All(char.IsAsciiHexDigit)))
            throw new ArgumentException($"Invalid {ExpectedManifestSha256Flag}");
        string spool = Path.GetFullPath(Required(RdbPathFlag));
        string data = Path.TrimEndingDirectorySeparator(Path.GetFullPath(Required(DataDirectoryFlag)));
        if (Path.EndsInDirectorySeparator(spool) || Directory.Exists(spool) || new FileInfo(spool).LinkTarget != null)
            throw new ArgumentException($"{RdbPathFlag} must name a regular file");
        if (ContainsPath(data, spool) || ContainsPath(spool, data))
            throw new ArgumentException($"{RdbPathFlag} and {DataDirectoryFlag} must not overlap");
        return Complete(new RestoreOptions(S3(), Required(ShardIdFlag), hash, spool, data,
            Boolean(AppendOnlyFlag, Required(AppendOnlyFlag))));
    }

    private static bool ContainsPath(string parent, string path)
    {
        string relative = Path.GetRelativePath(parent, path);
        return !Path.IsPathRooted(relative) && relative != ".." &&
            !relative.StartsWith(".." + Path.DirectorySeparatorChar, StringComparison.Ordinal);
    }
}
