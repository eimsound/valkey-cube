using System.Globalization;
using KubeMachinery.Apply;
using KubeMachinery.Apply.Builtins.Batch.V1;
using KubeMachinery.Apply.Builtins.Core.V1;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;
using static ValkeyCube.Protocol.ValkeyToolContract;
using static ValkeyCube.Workloads.Jobs.ToolTemplate;

namespace ValkeyCube.Workloads.Jobs;

public sealed record BackupShardTarget(string ShardId, string EndpointHost, int EndpointPort,
    IReadOnlyList<SlotRange> Slots, string? TlsServerName = null);

public static class BackupJobBuilder
{
    public const string DefaultToolImage = "ghcr.io/eimsound/" + BinaryName + ":0.1.0-preview.9";
    private const string Manifest = "/spool/" + BackupManifestFileName;
    private const string AuthPath = "/etc/valkey-backup-auth";
    private const string TlsPath = "/etc/valkey-tls";
    private const string ResultPath = "/dev/termination-log";

    public static JobApplyConfiguration Build(WorkloadTarget target, ValkeyBackup backup,
        IReadOnlyList<BackupShardTarget> shards, string valkeyVersion, string isolatedPrefix,
        string? toolImage = null, int? ttlSecondsAfterFinished = null)
    {
        var labels = WorkloadLabels.ForBackup(target, backup);
        // The Job retains target identity. Its Pods are tracked by backup UID
        // and must not match target-wide Pod selectors (including metrics).
        var podLabels = new Dictionary<string, string>(labels);
        podLabels.Remove(WorkloadLabels.TargetUid);
        if (backup.Spec!.Method != ValkeyBackupMethods.Rdb || backup.Spec.Destination.S3 is not { } s3)
            throw new ArgumentException("RDB backup requires an S3 destination", nameof(backup));
        if (!BackupCoverage.IsComplete(target.Names.BackupTopology, shards.Count, shards.Select(s => (s.ShardId, s.Slots))))
            throw new ArgumentException("Invalid backup shard coverage", nameof(shards));
        var spool = backup.Spec.Destination.Spool ?? new();
        var maxBytes = spool.MaxBytes ?? ParseKubernetesQuantityBytes(spool.SizeLimit);
        var metadata = backup.Metadata;
        var pod = target.Pod(MemberTier.Core);
        List<VolumeApplyConfiguration> volumes = [
            Spool("spool", spool),
            new() { Name = "capture-tmp", EmptyDir = new() },
            new() { Name = "verify-tmp", EmptyDir = new() },
            new() { Name = "upload-tmp", EmptyDir = new() },
            new() { Name = "auth", Secret = new()
            {
                SecretName = target.Names.Acl, DefaultMode = SecretMode,
                Items = [new() { Key = InternalUsers.Backup, Path = InternalUsers.Backup, Mode = SecretMode }]
            } }
        ];
        if (target.Tls.Enabled)
        {
            List<KeyToPathApplyConfiguration> items = [new() { Key = "ca.crt", Path = "ca.crt" }];
            if (target.Tls.RequireClientAuth)
                items.AddRange([new() { Key = "tls.crt", Path = "tls.crt" }, new() { Key = "tls.key", Path = "tls.key" }]);
            volumes.Add(new() { Name = "tls", Secret = new() { SecretName = target.TlsSecret, DefaultMode = SecretMode, Items = items } });
        }

        var init = shards.Select(shard => Capture(target, shard, shards.Count, metadata.Uid, valkeyVersion, maxBytes, toolImage)).ToList();
        init.Add(new()
        {
            Name = "verify-rdb",
            Image = pod.Image,
            ImagePullPolicy = pod.ImagePullPolicy,
            Command = ["/bin/sh"],
            Args = ["-eu", "-c", """for f in "$@"; do valkey-check-rdb "$f"; done""", "sh", .. shards.Select(RdbPath)],
            SecurityContext = Security(),
            VolumeMounts = ReadOnlySpool("verify-tmp")
        });
        var upload = Tool(SubcommandUpload, toolImage, [ManifestPathFlag, Manifest], ReadOnlySpool("upload-tmp"));
        AddS3(target, s3, isolatedPrefix, upload, volumes);
        upload.Args!.AddRange([ResultPathFlag, ResultPath]);
        upload.TerminationMessagePath = ResultPath;
        upload.TerminationMessagePolicy = "File";

        var spec = new PodSpecApplyConfiguration
        {
            RestartPolicy = "Never",
            AutomountServiceAccountToken = false,
            SecurityContext = new()
            {
                RunAsNonRoot = true,
                RunAsUser = 999,
                RunAsGroup = 999,
                FsGroup = 999,
                SeccompProfile = new() { Type = "RuntimeDefault" }
            },
            ImagePullSecrets = pod.ImagePullSecrets?.Select(name => new LocalObjectReferenceApplyConfiguration { Name = name }).ToList(),
            Volumes = volumes,
            InitContainers = init,
            Containers = [upload]
        };
        return JobApplyConfiguration.Create(WorkloadNaming.BackupJob(metadata.Name, metadata.Uid), target.Namespace)
            .WithOwnerReferences(new OwnerReferenceApplyConfiguration()
            {
                ApiVersion = backup.ApiVersion,
                Kind = backup.Kind,
                Name = metadata.Name,
                Uid = metadata.Uid,
                Controller = true,
                BlockOwnerDeletion = true
            })
            .WithLabels(labels)
            .WithSpec(new()
            {
                ActiveDeadlineSeconds = (long)TimeSpan.FromHours(1).TotalSeconds,
                BackoffLimit = 0,
                TtlSecondsAfterFinished = ttlSecondsAfterFinished,
                Template = PodTemplateSpecApplyConfiguration.Create().WithLabels(podLabels).WithSpec(spec)
            });
    }

    private static List<VolumeMountApplyConfiguration> ReadOnlySpool(string tmp) =>
    [
        new() { Name = "spool", MountPath = "/spool", ReadOnly = true },
        new() { Name = tmp, MountPath = "/tmp" }
    ];

    private static string RdbPath(BackupShardTarget shard) => $"/spool/{shard.ShardId}.rdb";

    private static ContainerApplyConfiguration Capture(WorkloadTarget target, BackupShardTarget shard, int shardCount, string backupUid,
        string valkeyVersion, long maxBytes, string? toolImage)
    {
        var host = shard.EndpointHost;
        if (host.Contains(':') && !host.StartsWith('[')) host = $"[{host}]";
        List<string> args = [
            EndpointFlag, FormattableString.Invariant($"{host}:{shard.EndpointPort}"),
            UsernameFlag, InternalUsers.Backup, PasswordFileFlag, AuthPath + "/" + InternalUsers.Backup,
            ValkeyVersionFlag, valkeyVersion, MaxBytesFlag, maxBytes.ToString(CultureInfo.InvariantCulture),
            ShardIdFlag, shard.ShardId
        ];
        if (shard.Slots.Count > 0)
            args.AddRange([SlotsFlag, string.Join(',', shard.Slots.Select(r => FormattableString.Invariant($"{r.Start}-{r.End}")))]);
        args.AddRange([RdbPathFlag, RdbPath(shard), ManifestPathFlag, Manifest, BackupUidFlag, backupUid, TargetUidFlag, target.Uid,
            SourceTopologyFlag, target.Names.BackupTopology, ExpectedShardCountFlag, shardCount.ToString(CultureInfo.InvariantCulture)]);
        List<VolumeMountApplyConfiguration> mounts = [
            new() { Name = "spool", MountPath = "/spool" },
            new() { Name = "capture-tmp", MountPath = "/tmp" },
            new() { Name = "auth", MountPath = AuthPath, ReadOnly = true }
        ];
        if (target.Tls.Enabled)
        {
            mounts.Add(new() { Name = "tls", MountPath = TlsPath, ReadOnly = true });
            args.AddRange([TlsCaFlag, TlsPath + "/ca.crt", TlsServerNameFlag, shard.TlsServerName ?? shard.EndpointHost]);
            if (target.Tls.RequireClientAuth)
                args.AddRange([TlsCertFlag, TlsPath + "/tls.crt", TlsKeyFlag, TlsPath + "/tls.key"]);
        }
        return Tool(SubcommandCapture, toolImage, args, mounts, WorkloadNaming.CaptureName(shard.ShardId));
    }

    // The CRD accepts integer quantities with an optional SI or IEC suffix.
    public static long ParseKubernetesQuantityBytes(string quantity)
    {
        var digits = quantity.AsSpan().IndexOfAnyExceptInRange('0', '9');
        if (digits < 0) digits = quantity.Length;
        var value = long.Parse(quantity.AsSpan(0, digits), NumberStyles.None, CultureInfo.InvariantCulture);
        ArgumentOutOfRangeException.ThrowIfZero(value);
        var suffix = quantity[digits..];
        if (suffix.Length == 0) return value;
        var power = "KMGTPE".IndexOf(suffix[0]) + 1;
        if (power == 0 || (suffix.Length != 1 && suffix[1..] != "i"))
            throw new FormatException($"Invalid spool quantity: {quantity}");
        var factor = suffix.Length == 1 ? 1000 : 1024;
        for (var i = 0; i < power; i++) value = checked(value * factor);
        return value;
    }
}
