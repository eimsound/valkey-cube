using ValkeyCube.Protocol;

namespace ValkeyCube.Storage;

/// <summary>
/// Placeholder assembly entry for DP2b object storage and cold-restore staging (implemented in Wave 1).
/// </summary>
public static class StorageContract
{
    public static string ExpectedManifestFileName => ValkeyToolContract.BackupManifestFileName;
}
