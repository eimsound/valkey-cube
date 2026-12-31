using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Amazon.Runtime;
using ValkeyCube.Protocol;
using ValkeyCube.Storage;
using static ValkeyCube.Protocol.ValkeyToolContract;

namespace ValkeyCube.Tool;

internal static partial class StorageCommands
{
    private static AWSCredentials Credentials(string? path)
    {
        if (path == null)
        {
            if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("AWS_ACCESS_KEY_ID")) ||
                string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("AWS_SECRET_ACCESS_KEY")))
                throw new ArgumentException($"Set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY or provide {S3CredentialsFileFlag}");
            return new EnvironmentVariablesAWSCredentials();
        }

        Dictionary<string, byte[]> values = new(StringComparer.Ordinal);
        if (Directory.Exists(path))
        {
            foreach (var file in Directory.EnumerateFiles(path))
            {
                var key = Path.GetFileName(file);
                if (!S3Validation.IsCredentialKey(key)) throw new ArgumentException("Expected dedicated S3 credentials");
                values.Add(key, File.ReadAllBytes(file));
            }
        }
        else
        {
            foreach (string raw in File.ReadLines(path, new UTF8Encoding(false, true)))
            {
                string line = raw.Trim();
                if (line.Length == 0 || line.StartsWith('#')) continue;
                int separator = line.IndexOf('=');
                if (separator < 1) throw new ArgumentException("Expected key=value in S3 credentials");
                string key = line[..separator].Trim() switch
                {
                    S3AccessKeyIdSecretKey or "AWS_ACCESS_KEY_ID" => S3AccessKeyIdSecretKey,
                    S3SecretAccessKeySecretKey or "AWS_SECRET_ACCESS_KEY" => S3SecretAccessKeySecretKey,
                    S3SessionTokenSecretKey or "AWS_SESSION_TOKEN" => S3SessionTokenSecretKey,
                    _ => throw new ArgumentException("Unknown S3 credential key")
                };
                if (!values.TryAdd(key, Encoding.UTF8.GetBytes(line[(separator + 1)..].Trim())))
                    throw new ArgumentException("Duplicate S3 credential key");
            }
        }
        return S3Validation.Credentials(values) ?? throw new ArgumentException("Invalid or incomplete S3 credentials");
    }

    private static S3ArtifactStore OpenStore(S3Options s3, int? partSize = null, int? maxConcurrency = null)
    {
        var options = new S3StoreOptions(s3.Endpoint, s3.Bucket, s3.Prefix, s3.Region, s3.ForcePathStyle,
            Credentials(s3.CredentialsFile));
        return new(options with
        {
            PartSize = partSize ?? options.PartSize,
            MaxConcurrency = maxConcurrency ?? options.MaxConcurrency
        });
    }

    private static string ResolveObject(string directory, string key)
    {
        if (string.IsNullOrWhiteSpace(key) || Path.IsPathRooted(key) || key.Contains('\\') || key.Contains('\0'))
            throw new InvalidDataException("Unsafe object key");
        string path = directory;
        foreach (string segment in key.Split('/'))
        {
            if (segment is "" or "." or ".." || Path.IsPathRooted(segment))
                throw new InvalidDataException("Unsafe object key segment");
            path = Path.Combine(path, segment);
            if (new FileInfo(path).LinkTarget != null)
                throw new InvalidDataException("Symlinks are not allowed in shard paths");
        }
        return path;
    }

    public static async Task UploadAsync(UploadOptions options, TextWriter stdout, CancellationToken ct)
    {
        var manifest = await ValkeyToolCli.ReadManifestAsync(options.ManifestPath, ct);
        string directory = Path.GetDirectoryName(options.ManifestPath)!;
        Dictionary<string, string> files = new(StringComparer.Ordinal);
        foreach (var shard in manifest.Shards)
            if (!files.TryAdd(shard.ShardId, ResolveObject(directory, shard.ObjectKey)))
                throw new InvalidDataException("Duplicate shard ID");

        using var store = OpenStore(options.S3, options.PartSize, options.MaxConcurrency);
        var uploaded = await store.UploadBackupAsync(manifest, files, ct);
        var summary = new ToolUploadSummary(ContractVersion, manifest.BackupUid, manifest.TargetUid,
            uploaded.ManifestKey, uploaded.ManifestSha256, uploaded.TotalBytes, manifest.Shards.Count);
        string json = JsonSerializer.Serialize(summary, ProtocolJsonContext.Default.ToolUploadSummary);
        await stdout.WriteLineAsync(json);
        if (options.ResultPath is { } result)
        {
            // Kubernetes can bind-mount the termination log itself. Preserve that inode.
            Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(result))!);
            await File.WriteAllTextAsync(result, json, ct);
        }
    }

    public static async Task<ValkeyToolExitCode> RestoreAsync(RestoreOptions options, TextWriter stderr, CancellationToken ct)
    {
        try
        {
            if (await StageAsync(options, ct)) return ValkeyToolExitCode.Success;
            await stderr.WriteLineAsync("Existing data does not match the requested restore");
            return ValkeyToolExitCode.RestoreConflict;
        }
        catch (S3ReadException e) when (e.IsNotFound && !ct.IsCancellationRequested)
        {
            await stderr.WriteLineAsync($"{BinaryName}: restore shard '{options.ShardId}': {e.Message}");
            return ValkeyToolExitCode.RestoreObjectNotFound;
        }
    }

    private static async Task<bool> StageAsync(RestoreOptions options, CancellationToken ct)
    {
        using var store = OpenStore(options.S3);
        DownloadedManifestResult downloaded;
        try { downloaded = await store.DownloadManifestAsync(options.ExpectedHash, ct); }
        catch (ArgumentException e) when (e.ParamName == "key")
        {
            throw new InvalidDataException("Invalid manifest object key", e);
        }
        var artifact = downloaded.Manifest.Shards.SingleOrDefault(s => s.ShardId == options.ShardId)
            ?? throw new InvalidDataException("Requested shard is missing from the backup");
        string data = options.DataDirectory;
        var directory = new DirectoryInfo(data);
        if (directory.Exists)
        {
            if ((directory.Attributes & FileAttributes.ReparsePoint) != 0) return false;
            var entries = directory.EnumerateFileSystemInfos().Take(3).ToArray();
            if (entries.Length != 0) return await MatchesAsync(data, entries, options.AppendOnly, artifact, ct);
        }
        else if (directory.LinkTarget != null || File.Exists(data)) return false;

        string spool = options.RdbPath;
        Directory.CreateDirectory(Path.GetDirectoryName(spool)!);
        var stale = new FileInfo(spool);
        if (stale.Exists)
        {
            if (!IsRegularFile(stale)) throw new ArgumentException($"{RdbPathFlag} must name a regular file");
            stale.Delete();
        }
        await store.DownloadAsync(artifact, spool, ct);
        try
        {
            await ColdRestoreStager.StageAsync(spool, data, options.AppendOnly, new(artifact.Length, artifact.Sha256), ct);
            return true;
        }
        finally { File.Delete(spool); }
    }

    // FileAttributes alone cannot distinguish Linux FIFOs, sockets and devices from regular files.
    [StructLayout(LayoutKind.Explicit, Size = 256)]
    private struct StatxBuffer
    {
        [FieldOffset(28)] public ushort Mode;
    }

    [LibraryImport("libc", EntryPoint = "statx", StringMarshalling = StringMarshalling.Utf8)]
    private static partial int Statx(int dirFd, string path, int flags, uint mask, out StatxBuffer result);

    private static bool IsRegularFile(FileSystemInfo entry)
    {
        if ((entry.Attributes & (FileAttributes.Directory | FileAttributes.ReparsePoint | FileAttributes.Device)) != 0)
            return false;
        if (!OperatingSystem.IsLinux()) return true;
        const int atFdcwd = -100, atSymlinkNoFollow = 0x100, statxType = 1, typeMask = 0xf000, regular = 0x8000;
        return Statx(atFdcwd, entry.FullName, atSymlinkNoFollow, statxType, out var status) == 0 &&
            (status.Mode & typeMask) == regular;
    }

    private static bool HasFile(FileSystemInfo[] entries, string name) =>
        entries.Any(e => e.Name == name && IsRegularFile(e));

    private static async Task<bool> MatchesAsync(string data, FileSystemInfo[] entries, bool appendOnly,
        ShardBackupArtifact artifact, CancellationToken ct)
    {
        try
        {
            if (entries.Length != 2 || !HasFile(entries, RestoreMarkerFileName)) return false;
            string payload = Path.Combine(data, RdbFileName);
            if (appendOnly)
            {
                var aof = entries.OfType<DirectoryInfo>().SingleOrDefault(e => e.Name == AofDirectoryName);
                if (aof == null || (aof.Attributes & FileAttributes.ReparsePoint) != 0) return false;
                var files = aof.EnumerateFileSystemInfos().Take(3).ToArray();
                if (files.Length != 2 || !HasFile(files, AofManifestFileName) || !HasFile(files, AofBaseRdbFileName))
                    return false;
                string manifest = await File.ReadAllTextAsync(Path.Combine(aof.FullName, AofManifestFileName), ct);
                if (manifest != $"file {AofBaseRdbFileName} seq 1 type b\n") return false;
                payload = Path.Combine(aof.FullName, AofBaseRdbFileName);
            }
            else if (!HasFile(entries, RdbFileName)) return false;
            string marker = await File.ReadAllTextAsync(Path.Combine(data, RestoreMarkerFileName), ct);
            if (!marker.Trim().Equals(artifact.Sha256, StringComparison.OrdinalIgnoreCase)) return false;
            await using var input = File.OpenRead(payload);
            if (input.Length != artifact.Length) return false;
            var digest = await RdbValidator.ValidateAsync(input, artifact.Length, ct);
            return digest.Length == artifact.Length && digest.Sha256.Equals(artifact.Sha256, StringComparison.OrdinalIgnoreCase);
        }
        catch (Exception e) when (e is IOException or InvalidDataException or UnauthorizedAccessException)
        {
            return false;
        }
    }
}
