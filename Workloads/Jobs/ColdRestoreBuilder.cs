using KubeMachinery.Apply.Builtins.Core.V1;
using ValkeyCube.Api.V1alpha1;
using static ValkeyCube.Protocol.ValkeyToolContract;

namespace ValkeyCube.Workloads.Jobs;

public sealed record ColdRestorePodOptions(string SourceShardId, ValkeyS3DestinationSpec S3, string IsolatedS3Prefix,
    bool AppendOnly, string? ExpectedManifestSha256 = null, ValkeyBackupSpoolSpec? Spool = null, string? ToolImage = null);

public static class ColdRestoreBuilder
{
    public static ContainerApplyConfiguration Build(WorkloadTarget target, ColdRestorePodOptions options,
        List<VolumeApplyConfiguration> volumes)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(options.SourceShardId);
        var restore = ToolTemplate.Tool(SubcommandRestore, options.ToolImage, [ShardIdFlag, options.SourceShardId],
        [
            new() { Name = "data", MountPath = "/data" },
            new() { Name = "restore-spool", MountPath = "/restore-spool" },
            new() { Name = "tmp", MountPath = "/tmp" }
        ]);
        restore.TerminationMessagePolicy = "FallbackToLogsOnError";
        volumes.Add(ToolTemplate.Spool("restore-spool", options.Spool ?? new()));
        ToolTemplate.AddS3(target, options.S3, options.IsolatedS3Prefix, restore, volumes);
        if (!string.IsNullOrWhiteSpace(options.ExpectedManifestSha256))
            restore.Args!.AddRange([ExpectedManifestSha256Flag, options.ExpectedManifestSha256]);
        restore.Args!.AddRange([RdbPathFlag, "/restore-spool/restore.rdb", DataDirectoryFlag, "/data",
            AppendOnlyFlag, options.AppendOnly ? "true" : "false"]);
        return restore;
    }
}
