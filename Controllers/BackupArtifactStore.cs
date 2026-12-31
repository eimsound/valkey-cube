using Amazon.Runtime;
using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Storage;

namespace ValkeyCube.Controllers;

public interface IBackupArtifactStore
{
    Task<DownloadedManifestResult> DownloadManifestAsync(string ns, ValkeyS3DestinationSpec s3, string isolatedPrefix,
        string? expectedManifestSha256, CancellationToken ct);
    Task DeleteBackupPrefixAsync(string ns, ValkeyS3DestinationSpec s3, string isolatedPrefix, CancellationToken ct);
}

public sealed class LiveBackupArtifactStore(IReader reader) : IBackupArtifactStore
{
    internal static string Prefix(ValkeyS3DestinationSpec s3, string id) =>
        string.IsNullOrWhiteSpace(s3.Prefix?.Trim('/')) ? id : $"{s3.Prefix.Trim('/')}/{id}";

    internal static bool ValidEndpoints(ValkeyBackupDestinationSpec destination) =>
        S3Validation.TryEndpoint(destination.S3?.Endpoint, out _) &&
        S3Validation.TryEndpoint(destination.VolumeSnapshot?.ExportCloneToS3?.Endpoint, out _);

    private async Task<S3ArtifactStore> OpenAsync(string ns, ValkeyS3DestinationSpec s3, string prefix, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(prefix.Trim('/'));
        if (!S3Validation.TryEndpoint(s3.Endpoint, out var endpoint)) throw new ArgumentException("Invalid S3 endpoint");
        AWSCredentials credentials;
        if (string.IsNullOrWhiteSpace(s3.CredentialsSecretName)) credentials = new EnvironmentVariablesAWSCredentials();
        else
        {
            var secret = await reader.GetAsync<V1Secret>(new(ns, s3.CredentialsSecretName), ct);
            credentials = S3Validation.Credentials(secret.Data) ?? throw new InvalidDataException("Invalid S3 credentials");
        }
        return new(new(endpoint, s3.Bucket, prefix, s3.Region, s3.ForcePathStyle, credentials));
    }

    public async Task<DownloadedManifestResult> DownloadManifestAsync(string ns, ValkeyS3DestinationSpec s3,
        string isolatedPrefix, string? expectedManifestSha256, CancellationToken ct)
    {
        using var store = await OpenAsync(ns, s3, isolatedPrefix, ct);
        return await store.DownloadManifestAsync(expectedManifestSha256, ct);
    }

    public async Task DeleteBackupPrefixAsync(string ns, ValkeyS3DestinationSpec s3, string isolatedPrefix, CancellationToken ct)
    {
        using var store = await OpenAsync(ns, s3, isolatedPrefix, ct);
        await store.DeleteBackupAsync(ct);
    }
}
