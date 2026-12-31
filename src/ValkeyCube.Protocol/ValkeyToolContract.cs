using System.Text.Json.Serialization;

namespace ValkeyCube.Protocol;

/// <summary>
/// Versioned CLI and artifact contract shared between DP3 workload templates and DP7b valkey-tool.
/// </summary>
public static class ValkeyToolContract
{
    public const int ContractVersion = 1;
    public const string BinaryName = "valkey-tool";

    public const string SubcommandCapture = "capture";
    public const string SubcommandUpload = "upload";
    public const string SubcommandRestore = "restore";

    public const string SupportedValkeyMinimumVersion = "9.2.0";
    public const string SupportedRdbMagic = "VALKEY081";
    public const string AofManifestFileName = "appendonly.aof.manifest";
    public const string AofBaseRdbFileName = "appendonly.aof.1.base.rdb";
    public const string BackupManifestFileName = "backup-manifest.json";
    public const string RdbFileName = "dump.rdb";
    public const string AofDirectoryName = "appendonlydir";
    public const string RestoreMarkerFileName = ".valkey-restore-complete";

    public const string VersionFlag = "--contract-version";
    public const string EndpointFlag = "--endpoint";
    public const string UsernameFlag = "--username";
    public const string PasswordFileFlag = "--password-file";
    public const string TlsCaFlag = "--tls-ca";
    public const string TlsCertFlag = "--tls-cert";
    public const string TlsKeyFlag = "--tls-key";
    public const string TlsServerNameFlag = "--tls-server-name";
    public const string ValkeyVersionFlag = "--valkey-version";
    public const string MaxBytesFlag = "--max-bytes";
    public const string IdleTimeoutSecondsFlag = "--idle-timeout-seconds";
    public const string TotalTimeoutSecondsFlag = "--total-timeout-seconds";
    public const string RdbPathFlag = "--rdb-path";
    public const string ManifestPathFlag = "--manifest-path";
    public const string BackupUidFlag = "--backup-uid";
    public const string TargetUidFlag = "--target-uid";
    public const string ShardIdFlag = "--shard-id";
    public const string SlotsFlag = "--slots";
    public const string ObjectKeyFlag = "--object-key";
    public const string ExpectedManifestSha256Flag = "--expected-manifest-sha256";
    public const string ResultPathFlag = "--result-path";
    public const string S3EndpointFlag = "--s3-endpoint";
    public const string S3RegionFlag = "--s3-region";
    public const string S3BucketFlag = "--s3-bucket";
    public const string S3PrefixFlag = "--s3-prefix";
    public const string S3ForcePathStyleFlag = "--s3-force-path-style";
    public const string S3CredentialsFileFlag = "--s3-credentials-file";
    public const string PartSizeFlag = "--part-size";
    public const string MaxConcurrencyFlag = "--max-concurrency";
    public const string DataDirectoryFlag = "--data-dir";
    public const string AppendOnlyFlag = "--appendonly";

    public const string S3AccessKeyIdSecretKey = "accessKeyId";
    public const string S3SecretAccessKeySecretKey = "secretAccessKey";
    public const string S3SessionTokenSecretKey = "sessionToken";
}

public enum ValkeyToolExitCode
{
    Success = 0,
    Failure = 1,
    Usage = 2,
    Protocol = 3,
    Integrity = 4,
    Storage = 5,
    RestoreConflict = 6,
    Timeout = 7,
    RestoreObjectNotFound = 8,
    Cancelled = 130
}

public sealed record BackupManifest(int ContractVersion, string BackupUid, string TargetUid,
    DateTimeOffset CreatedAt, IReadOnlyList<ShardBackupArtifact> Shards);

public sealed record ShardBackupArtifact(string ShardId, string ObjectKey, long Length, string Sha256,
    string ReplicationId, long Offset, IReadOnlyList<SlotRange> Slots);

public sealed record ToolUploadSummary(int ContractVersion, string BackupUid, string TargetUid,
    string ManifestKey, string ManifestSha256, long TotalBytes, int ShardCount);

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true)]
[JsonSerializable(typeof(BackupManifest))]
[JsonSerializable(typeof(ShardBackupArtifact))]
[JsonSerializable(typeof(ToolUploadSummary))]
public partial class ProtocolJsonContext : JsonSerializerContext;
