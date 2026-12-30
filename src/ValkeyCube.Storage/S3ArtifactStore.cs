using System.Net;
using System.Security.Cryptography;
using System.Text.Json;
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using ValkeyCube.Protocol;

namespace ValkeyCube.Storage;

public sealed record S3StoreOptions(Uri Endpoint, string Bucket, string Prefix, string Region,
    bool ForcePathStyle, AWSCredentials Credentials, int PartSize = 16 * 1024 * 1024, int MaxConcurrency = 4);

/// <summary>Keys in manifests are relative to the configured prefix. A backup owns a unique prefix.</summary>
public sealed class S3ArtifactStore : IDisposable
{
    private const int MaxManifestBytes = 16 * 1024 * 1024;
    private readonly AmazonS3Client client;
    private readonly S3StoreOptions options;

    public S3ArtifactStore(S3StoreOptions options)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(options.Bucket);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.Region);
        ArgumentNullException.ThrowIfNull(options.Credentials);
        if (options.PartSize < 5 * 1024 * 1024 || options.MaxConcurrency is < 1 or > 64)
            throw new ArgumentOutOfRangeException(nameof(options));
        this.options = options;
        client = new AmazonS3Client(options.Credentials, new AmazonS3Config
        {
            ServiceURL = options.Endpoint.AbsoluteUri,
            AuthenticationRegion = options.Region,
            ForcePathStyle = options.ForcePathStyle,
            MaxErrorRetry = 0,
            RequestChecksumCalculation = RequestChecksumCalculation.WHEN_REQUIRED
        });
    }

    public void Dispose() => client.Dispose();

    private string Key(string relative)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(relative);
        string prefix = options.Prefix.Trim('/');
        string key = prefix.Length > 0 ? $"{prefix}/{relative}" : relative;
        if (key.Contains('\\') || key.Split('/').Any(s => s is "" or "." or ".."))
            throw new ArgumentException("Invalid relative object key", nameof(relative));
        return key;
    }

    private string ArtifactKey(ShardBackupArtifact artifact)
    {
        if (artifact.ObjectKey == ValkeyToolContract.BackupManifestFileName || artifact.Length <= 0 ||
            artifact.Sha256.Length != 64 || !artifact.Sha256.All(char.IsAsciiHexDigit))
            throw new InvalidDataException("Invalid artifact descriptor");
        return Key(artifact.ObjectKey);
    }

    private void ValidateManifest(BackupManifest manifest)
    {
        if (manifest.ContractVersion != ValkeyToolContract.ContractVersion || manifest.Shards.Count == 0 ||
            string.IsNullOrWhiteSpace(manifest.BackupUid) || string.IsNullOrWhiteSpace(manifest.TargetUid))
            throw new InvalidDataException("Invalid backup manifest");
        HashSet<string> ids = [];
        HashSet<string> keys = [];
        bool[] assigned = new bool[16384];
        foreach (var shard in manifest.Shards)
        {
            if (shard is null || string.IsNullOrWhiteSpace(shard.ShardId) || !ids.Add(shard.ShardId) ||
                !keys.Add(ArtifactKey(shard)) || shard.Offset < 0 || shard.ReplicationId.Length != 40 ||
                !shard.ReplicationId.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Invalid or duplicate shard");
            foreach (var range in shard.Slots)
            {
                if (range.Start < 0 || range.End >= assigned.Length || range.Start > range.End)
                    throw new InvalidDataException("Invalid slot range");
                for (int slot = range.Start; slot <= range.End; slot++)
                {
                    if (assigned[slot]) throw new InvalidDataException("Overlapping slot ranges");
                    assigned[slot] = true;
                }
            }
        }
    }

    public async Task UploadBackupAsync(BackupManifest manifest, IReadOnlyDictionary<string, string> filesByShardId,
        CancellationToken ct = default)
    {
        // Freeze the commit bytes before any upload and only publish descriptors we verified.
        manifest = manifest with { Shards = manifest.Shards.ToArray() };
        ValidateManifest(manifest);
        byte[] json = JsonSerializer.SerializeToUtf8Bytes(manifest, ProtocolJsonContext.Default.BackupManifest);
        if (json.Length > MaxManifestBytes) throw new InvalidDataException("Manifest too large");
        foreach (var shard in manifest.Shards)
            await UploadAsync(filesByShardId[shard.ShardId], shard, ct);

        using var body = new MemoryStream(json, writable: false);
        await PutAsync(Key(ValkeyToolContract.BackupManifestFileName), body, SHA256.HashData(json), "application/json", ct);
    }

    public async Task<BackupManifest> DownloadManifestAsync(CancellationToken ct = default)
    {
        using var response = await client.GetObjectAsync(options.Bucket, Key(ValkeyToolContract.BackupManifestFileName), ct);
        if (response.ContentLength is <= 0 or > MaxManifestBytes) throw new InvalidDataException("Invalid manifest size");
        var manifest = await JsonSerializer.DeserializeAsync(response.ResponseStream, ProtocolJsonContext.Default.BackupManifest, ct)
            ?? throw new InvalidDataException("Missing manifest");
        ValidateManifest(manifest);
        return manifest;
    }

    public async Task UploadAsync(string path, ShardBackupArtifact artifact, CancellationToken ct = default)
    {
        string key = ArtifactKey(artifact);
        await using var file = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 65536, true);
        if (file.Length != artifact.Length) throw new InvalidDataException("File length mismatch");
        byte[] hash = await SHA256.HashDataAsync(file, ct);
        CheckHash(hash, artifact);
        file.Position = 0;
        if (file.Length < options.PartSize)
            await PutAsync(key, file, hash, "application/octet-stream", ct);
        else
            await MultipartAsync(key, file, ct);

        // Multipart ETags aren't whole-file hashes. Validate the stored object before publishing its key.
        await ReadVerifiedAsync(artifact, Stream.Null, ct);
    }

    private Task PutAsync(string key, Stream stream, byte[] digest, string type, CancellationToken ct) =>
        client.PutObjectAsync(new PutObjectRequest
        {
            BucketName = options.Bucket,
            Key = key,
            ContentType = type,
            InputStream = stream,
            AutoCloseStream = false,
            UseChunkEncoding = false,
            IfNoneMatch = "*",
            ChecksumSHA256 = Convert.ToBase64String(digest)
        }, ct);

    private async Task MultipartAsync(string key, FileStream file, CancellationToken ct)
    {
        long count = 1 + (file.Length - 1) / options.PartSize;
        if (count > 10000) throw new InvalidDataException("Increase part size to fit S3's 10000 part limit");
        var parts = new PartETag[count];
        var upload = await client.InitiateMultipartUploadAsync(new InitiateMultipartUploadRequest
        {
            BucketName = options.Bucket,
            Key = key
        }, ct);
        try
        {
            var parallel = new ParallelOptions { MaxDegreeOfParallelism = options.MaxConcurrency, CancellationToken = ct };
            await Parallel.ForEachAsync(Enumerable.Range(0, parts.Length), parallel, async (index, token) =>
            {
                long offset = (long)index * options.PartSize;
                for (int attempt = 0; ; attempt++)
                {
                    try
                    {
                        var result = await client.UploadPartAsync(new UploadPartRequest
                        {
                            BucketName = options.Bucket,
                            Key = key,
                            UploadId = upload.UploadId,
                            PartNumber = index + 1,
                            FilePath = file.Name,
                            FilePosition = offset,
                            PartSize = Math.Min(options.PartSize, file.Length - offset),
                            UseChunkEncoding = false
                        }, token);
                        if (string.IsNullOrWhiteSpace(result.ETag)) throw new InvalidDataException("Missing part ETag");
                        parts[index] = new PartETag(index + 1, result.ETag);
                        break;
                    }
                    catch (Exception e) when (attempt < 2 && IsTransient(e))
                    {
                        await Task.Delay(100 << attempt, token);
                    }
                }
            });
            await client.CompleteMultipartUploadAsync(new CompleteMultipartUploadRequest
            {
                BucketName = options.Bucket,
                Key = key,
                UploadId = upload.UploadId,
                PartETags = parts.ToList(),
                IfNoneMatch = "*"
            }, ct);
        }
        catch (Exception failure)
        {
            using var cleanup = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            try { await client.AbortMultipartUploadAsync(options.Bucket, key, upload.UploadId, cleanup.Token); }
            catch (Exception abort) { throw new AggregateException(failure, abort); }
            throw;
        }
    }

    private static bool IsTransient(Exception e) => e is IOException or HttpRequestException or
        AmazonServiceException { StatusCode: >= HttpStatusCode.InternalServerError or HttpStatusCode.RequestTimeout or HttpStatusCode.TooManyRequests };

    public async Task DownloadAsync(ShardBackupArtifact artifact, string destination, CancellationToken ct = default)
    {
        string temp = destination + "." + Guid.NewGuid().ToString("N") + ".partial";
        bool created = false;
        try
        {
            await using (var file = new FileStream(temp, FileMode.CreateNew, FileAccess.Write, FileShare.None, 65536, true))
            {
                created = true;
                await ReadVerifiedAsync(artifact, file, ct);
                file.Flush(flushToDisk: true);
            }
            ct.ThrowIfCancellationRequested();
            File.Move(temp, destination);
            created = false;
        }
        finally { if (created) File.Delete(temp); }
    }

    private async Task ReadVerifiedAsync(ShardBackupArtifact artifact, Stream destination, CancellationToken ct)
    {
        using var response = await client.GetObjectAsync(options.Bucket, ArtifactKey(artifact), ct);
        if (response.ContentLength != artifact.Length) throw new InvalidDataException("Object length mismatch");
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        long remaining = artifact.Length;
        byte[] buffer = new byte[65536];
        while (true)
        {
            int read = await response.ResponseStream.ReadAsync(buffer, ct);
            if (read == 0) break;
            if (read > remaining) throw new InvalidDataException("Object too large");
            remaining -= read;
            hash.AppendData(buffer, 0, read);
            await destination.WriteAsync(buffer.AsMemory(0, read), ct);
        }
        if (remaining != 0) throw new InvalidDataException("Truncated object");
        CheckHash(hash.GetHashAndReset(), artifact);
    }

    private static void CheckHash(byte[] digest, ShardBackupArtifact artifact)
    {
        if (!Convert.ToHexString(digest).Equals(artifact.Sha256, StringComparison.OrdinalIgnoreCase))
            throw new InvalidDataException("Artifact SHA-256 mismatch");
    }
}
