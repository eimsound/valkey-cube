using System.Globalization;
using k8s.Models;
using KubeMachinery.Apply.Builtins.Core.V1;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Storage;
using static ValkeyCube.Protocol.ValkeyToolContract;

namespace ValkeyCube.Workloads.Jobs;

internal static class ToolTemplate
{
    internal const int SecretMode = 288; // 0440
    private const string S3Path = "/etc/valkey-s3";

    internal static SecurityContextApplyConfiguration Security() => new()
    {
        AllowPrivilegeEscalation = false,
        ReadOnlyRootFilesystem = true,
        Capabilities = new() { Drop = ["ALL"] }
    };

    internal static ContainerApplyConfiguration Tool(string command, string? image, List<string> args,
        List<VolumeMountApplyConfiguration> mounts, string? name = null) => new()
        {
            Name = name ?? command,
            Image = image ?? BackupJobBuilder.DefaultToolImage,
            Command = ["/" + BinaryName],
            Args = [command, VersionFlag, ContractVersion.ToString(CultureInfo.InvariantCulture), .. args],
            SecurityContext = Security(),
            VolumeMounts = mounts
        };

    internal static VolumeApplyConfiguration Spool(string name, ValkeyBackupSpoolSpec spool)
    {
        // The CRD spells decimal kilo as K. Kubernetes ResourceQuantity expects k.
        var limit = spool.SizeLimit;
        var size = new ResourceQuantity(limit.EndsWith('K') ? limit[..^1] + "k" : limit);
        return spool.StorageType switch
        {
            "EmptyDir" => new() { Name = name, EmptyDir = new() { SizeLimit = size } },
            "EphemeralPvc" => new()
            {
                Name = name,
                Ephemeral = new()
                {
                    VolumeClaimTemplate = new()
                    {
                        Spec = new()
                        {
                            AccessModes = [ValkeyAccessModes.ReadWriteOncePod],
                            StorageClassName = spool.StorageClassName,
                            Resources = new() { Requests = new() { ["storage"] = size } }
                        }
                    }
                }
            },
            _ => throw new ArgumentException("Unknown spool storage type", nameof(spool))
        };
    }

    internal static void AddS3(WorkloadTarget target, ValkeyS3DestinationSpec s3, string isolatedPrefix,
        ContainerApplyConfiguration container, List<VolumeApplyConfiguration> volumes)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(isolatedPrefix);
        var args = container.Args!;
        args.AddRange([S3BucketFlag, s3.Bucket]);
        if (!S3Validation.TryEndpoint(s3.Endpoint, out _)) throw new ArgumentException("Invalid S3 endpoint", nameof(s3));
        if (s3.Endpoint != null) args.AddRange([S3EndpointFlag, s3.Endpoint]);
        args.AddRange([S3RegionFlag, s3.Region, S3PrefixFlag, isolatedPrefix, S3ForcePathStyleFlag, s3.ForcePathStyle ? "true" : "false"]);
        if (string.IsNullOrWhiteSpace(s3.CredentialsSecretName)) return;

        if (target.IsReservedSecret(s3.CredentialsSecretName))
            throw new ArgumentException("Use a dedicated S3 credentials Secret", nameof(s3));
        args.AddRange([S3CredentialsFileFlag, S3Path]);
        container.VolumeMounts!.Add(new() { Name = "s3", MountPath = S3Path, ReadOnly = true });
        // Separate projections keep the two permanent keys required while allowing an absent session token.
        volumes.Add(new()
        {
            Name = "s3",
            Projected = new()
            {
                DefaultMode = SecretMode,
                Sources = [
                    new() { Secret = new() { Name = s3.CredentialsSecretName,
                        Items = [Key(S3AccessKeyIdSecretKey), Key(S3SecretAccessKeySecretKey)] } },
                    new() { Secret = new() { Name = s3.CredentialsSecretName,
                        Items = [Key(S3SessionTokenSecretKey)], Optional = true } }
                ]
            }
        });

        static KeyToPathApplyConfiguration Key(string key) => new() { Key = key, Path = key };
    }
}
