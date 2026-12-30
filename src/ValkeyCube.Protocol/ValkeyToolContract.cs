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
}
