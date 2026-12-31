using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text.Json;
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using ValkeyCube.Protocol;

namespace ValkeyCube.Storage;

public sealed record S3StoreOptions(Uri? Endpoint, string Bucket, string? Prefix, string Region,
    bool ForcePathStyle, AWSCredentials Credentials, int PartSize = 16 * 1024 * 1024, int MaxConcurrency = 4);

/// <summary>TotalBytes is the sum of the verified shard payload lengths.</summary>
public sealed record UploadedBackupResult(string ManifestKey, string ManifestSha256, long TotalBytes);
public sealed record DownloadedManifestResult(BackupManifest Manifest, string ManifestSha256);

public sealed class S3ReadException : IOException
{
    public bool IsNotFound { get; }

    internal S3ReadException(string key, string detail, Exception cause, bool isNotFound = false)
        : base($"S3 object '{key}' {detail}", cause) => IsNotFound = isNotFound;
}

/// <summary>Keys in manifests are relative to the configured prefix. A backup owns a unique prefix.</summary>
public sealed class S3ArtifactStore : IDisposable
{
    private const int MaxManifestBytes = 16 * 1024 * 1024;
    private readonly AmazonS3Client client;
    private readonly S3StoreOptions options;
    private readonly string prefix;

    public S3ArtifactStore(S3StoreOptions options)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(options.Bucket);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.Region);
        ArgumentNullException.ThrowIfNull(options.Credentials);
        if (options.PartSize < 5 * 1024 * 1024 || options.MaxConcurrency is < 1 or > 64)
            throw new ArgumentOutOfRangeException(nameof(options));
        this.options = options;
        prefix = (options.Prefix ?? string.Empty).Trim('/');
        if (prefix.Length > 0) ValidateKey(prefix);
        var config = new AmazonS3Config
        {
            ForcePathStyle = options.ForcePathStyle,
            MaxErrorRetry = 0,
            RequestChecksumCalculation = RequestChecksumCalculation.WHEN_REQUIRED
        };
        if (options.Endpoint == null)
            config.RegionEndpoint = Amazon.RegionEndpoint.GetBySystemName(options.Region);
        else
        {
            config.ServiceURL = options.Endpoint.AbsoluteUri;
            config.AuthenticationRegion = options.Region;
        }
        client = new AmazonS3Client(options.Credentials, config);
    }

    public void Dispose() => client.Dispose();

    private string Key(string relative)
    {
        ValidateKey(relative);
        return prefix.Length > 0 ? $"{prefix}/{relative}" : relative;
    }

    private static void ValidateKey(string key)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        if (key.Contains('\\') || key.Split('/').Any(s => s is "" or "." or ".."))
            throw new ArgumentException("Invalid relative object key", nameof(key));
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

    public async Task<UploadedBackupResult> UploadBackupAsync(BackupManifest manifest,
        IReadOnlyDictionary<string, string> filesByShardId, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(filesByShardId);
        // Freeze the commit bytes and file mapping before the first remote write.
        manifest = manifest with { Shards = manifest.Shards.ToArray() };
        ValidateManifest(manifest);
        var files = new Dictionary<string, string>(filesByShardId, StringComparer.Ordinal);
        if (files.Count != manifest.Shards.Count)
            throw new ArgumentException("File mapping must match the manifest shards", nameof(filesByShardId));
        foreach (var shard in manifest.Shards)
        {
            if (!files.TryGetValue(shard.ShardId, out string? path))
                throw new ArgumentException("Missing shard file mapping", nameof(filesByShardId));
            if (!File.Exists(path)) throw new FileNotFoundException("Missing shard file", path);
        }
        long totalBytes = manifest.Shards.Sum(shard => shard.Length);
        byte[] json = JsonSerializer.SerializeToUtf8Bytes(manifest, ProtocolJsonContext.Default.BackupManifest);
        if (json.Length > MaxManifestBytes) throw new InvalidDataException("Manifest too large");
        foreach (var shard in manifest.Shards)
            await UploadAsync(files[shard.ShardId], shard, ct);

        string key = Key(ValkeyToolContract.BackupManifestFileName);
        byte[] hash = SHA256.HashData(json);
        using var body = new MemoryStream(json, writable: false);
        await PutAsync(key, body, hash, "application/json", ct);
        var verified = await DownloadManifestAsync(Convert.ToHexStringLower(hash), ct);
        return new(key, verified.ManifestSha256, totalBytes);
    }

    private static bool IsMissingKeyCode(string? code) => code is "NoSuchKey" or "NotFound";

    private static async Task<T> ReadWithRetriesAsync<T>(string key, Func<Task<T>> read, CancellationToken ct)
    {
        const int maxAttempts = 3;
        for (int attempt = 1; ; attempt++)
        {
            try { return await read(); }
            catch (AmazonS3Exception e) when (e.StatusCode == HttpStatusCode.NotFound || IsMissingKeyCode(e.ErrorCode))
            {
                var code = IsMissingKeyCode(e.ErrorCode) ? $", {e.ErrorCode}" : "";
                throw new S3ReadException(key, $"not found (HTTP {(int)e.StatusCode}{code})", e, isNotFound: true);
            }
            catch (Exception e) when (!ct.IsCancellationRequested &&
                (IsTransient(e) || e is SocketException or TimeoutException or OperationCanceledException))
            {
                if (attempt == maxAttempts)
                {
                    var reason = e is AmazonServiceException service ? $"HTTP {(int)service.StatusCode}" : "network error";
                    throw new S3ReadException(key, $"unavailable after {attempt} attempts ({reason})", e);
                }
                await Task.Delay(100 << (attempt - 1), ct);
            }
        }
    }

    public async Task<DownloadedManifestResult> DownloadManifestAsync(string? expectedManifestSha256 = null,
        CancellationToken ct = default)
    {
        if (expectedManifestSha256 != null &&
            (expectedManifestSha256.Length != 64 || !expectedManifestSha256.All(char.IsAsciiHexDigit)))
            throw new ArgumentException("Expected a SHA-256 hex digest", nameof(expectedManifestSha256));

        string key = Key(ValkeyToolContract.BackupManifestFileName);
        return await ReadWithRetriesAsync(key, () => ReadManifestAsync(key, expectedManifestSha256, ct), ct);
    }

    private async Task<DownloadedManifestResult> ReadManifestAsync(string key, string? expectedManifestSha256, CancellationToken ct)
    {
        using var response = await client.GetObjectAsync(options.Bucket, key, ct);
        if (response.ContentLength > MaxManifestBytes) throw new InvalidDataException("Manifest too large");
        using var body = new MemoryStream();
        byte[] buffer = new byte[65536];
        while (true)
        {
            int remaining = MaxManifestBytes - (int)body.Length;
            int read = await response.ResponseStream.ReadAsync(buffer.AsMemory(0, Math.Min(buffer.Length, remaining + 1)), ct);
            if (read == 0) break;
            if (read > remaining) throw new InvalidDataException("Manifest too large");
            body.Write(buffer, 0, read);
        }
        if (body.Length == 0) throw new InvalidDataException("Empty manifest");
        var json = body.GetBuffer().AsSpan(0, (int)body.Length);
        string hash = Convert.ToHexStringLower(SHA256.HashData(json));
        if (expectedManifestSha256 != null && !hash.Equals(expectedManifestSha256, StringComparison.OrdinalIgnoreCase))
            throw new InvalidDataException("Manifest SHA-256 mismatch");
        var manifest = JsonSerializer.Deserialize(json, ProtocolJsonContext.Default.BackupManifest)
            ?? throw new InvalidDataException("Missing manifest");
        ValidateManifest(manifest);
        return new(manifest, hash);
    }

    public async Task DeleteBackupAsync(CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(prefix))
            throw new InvalidOperationException("Backup deletion requires a non-empty prefix");
        var request = new ListObjectsV2Request { BucketName = options.Bucket, Prefix = prefix + "/" };
        while (true)
        {
            var page = await client.ListObjectsV2Async(request, ct);
            foreach (var item in page.S3Objects ?? [])
            {
                if (item.Key == null || !item.Key.StartsWith(request.Prefix, StringComparison.Ordinal) ||
                    item.Key.Contains('\\') || item.Key.Split('/').Any(segment => segment is "." or ".."))
                    throw new InvalidDataException("Unsafe object key in backup listing");
                try { await client.DeleteObjectAsync(options.Bucket, item.Key, ct); }
                catch (AmazonS3Exception e) when (e.StatusCode == HttpStatusCode.NotFound || e.ErrorCode == "NoSuchKey") { }
            }
            if (page.IsTruncated != true) return;
            if (string.IsNullOrEmpty(page.NextContinuationToken) || page.NextContinuationToken == request.ContinuationToken)
                throw new InvalidDataException("Invalid S3 continuation token");
            request.ContinuationToken = page.NextContinuationToken;
        }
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
        // Once streaming starts, a failed download must discard its partial file.
        // A fresh init attempt can restart it without replaying bytes into the destination.
        string key = ArtifactKey(artifact);
        using var response = await ReadWithRetriesAsync(key, () => client.GetObjectAsync(options.Bucket, key, ct), ct);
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
