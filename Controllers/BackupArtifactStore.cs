using System.Text;
using Amazon.Runtime;
using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Storage;
using ValkeyCube.Workloads;
using static ValkeyCube.Protocol.ValkeyToolContract;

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

    // The callers hold the target binding. Check names before either mounting or reading credentials.
    internal static bool Collision(WorkloadTarget target, ValkeyS3DestinationSpec s3) =>
        s3.CredentialsSecretName == target.Names.Acl || s3.CredentialsSecretName == target.TlsSecret;

    private async Task<S3ArtifactStore> OpenAsync(string ns, ValkeyS3DestinationSpec s3, string prefix, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(prefix.Trim('/'));
        AWSCredentials credentials;
        if (string.IsNullOrWhiteSpace(s3.CredentialsSecretName)) credentials = new EnvironmentVariablesAWSCredentials();
        else
        {
            var secret = await reader.GetAsync<V1Secret>(new(ns, s3.CredentialsSecretName), ct);
            if (secret.Data == null || secret.Data.ContainsKey("users.acl") || secret.Data.ContainsKey("tls.key"))
                throw new InvalidDataException("Expected dedicated S3 credentials");
            string? Read(string key) => secret.Data.TryGetValue(key, out var bytes)
                ? new UTF8Encoding(false, true).GetString(bytes).TrimEnd('\r', '\n') : null;
            var access = Read(S3AccessKeyIdSecretKey);
            var password = Read(S3SecretAccessKeySecretKey);
            if (string.IsNullOrWhiteSpace(access) || string.IsNullOrWhiteSpace(password))
                throw new InvalidDataException("Incomplete S3 credentials");
            credentials = Read(S3SessionTokenSecretKey) is { Length: > 0 } token
                ? new SessionAWSCredentials(access, password, token)
                : new BasicAWSCredentials(access, password);
        }
        Uri? endpoint = string.IsNullOrWhiteSpace(s3.Endpoint) ? null : new(s3.Endpoint, UriKind.Absolute);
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
