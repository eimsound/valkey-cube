using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using ValkeyCube.Protocol;
using static ValkeyCube.Protocol.ValkeyToolContract;

namespace ValkeyCube.Tool;

internal static class CaptureCommand
{
    public static async Task RunAsync(CaptureOptions options, CancellationToken ct)
    {
        BackupManifest? manifest = options.Manifest == null ? null : await PrepareManifestAsync(options.Manifest, options, ct);
        var transfer = options.Transfer;
        if (options.Auth is { } auth)
        {
            string password = (await File.ReadAllTextAsync(auth.PasswordFile, ct)).TrimEnd('\r', '\n');
            if (password.Length == 0) throw new ArgumentException("Empty Valkey password");
            transfer = transfer with { Credentials = new(auth.Username, password) };
        }

        var client = new ValkeyClientOptions(options.Endpoint);
        using var certificate = options.Tls?.Certificate is { } cert
            ? X509Certificate2.CreateFromPemFile(cert, options.Tls.Key) : null;
        var roots = new X509Certificate2Collection();
        try
        {
            if (options.Tls is { } tls)
            {
                roots.ImportFromPemFile(tls.Ca);
                client = client with { Tls = new(tls.ServerName, roots.ToArray(), certificate) };
            }
            Directory.CreateDirectory(Path.GetDirectoryName(options.RdbPath)!);
            var replication = new ReplicationTransferClient(client, transfer);
            var capture = await CaptureAsync(replication, options.RdbPath, ct);
            if (manifest != null && options.Manifest != null)
            {
                var artifact = new ShardBackupArtifact(options.ShardId, options.ObjectKey, capture.Digest.Length,
                    capture.Digest.Sha256, capture.ReplicationId, capture.Offset, options.Slots);
                var shards = manifest.Shards.Append(artifact).OrderBy(s => s.ShardId, StringComparer.Ordinal).ToArray();
                await WriteManifestAsync(options.Manifest.Path, manifest with { Shards = shards }, ct);
            }
        }
        finally
        {
            foreach (var root in roots) root.Dispose();
        }
    }

    private static async Task<ReplicationCapture> CaptureAsync(ReplicationTransferClient client, string path, CancellationToken ct)
    {
        if (!File.Exists(path)) return await client.CaptureAsync(path, ct);

        // A retried init container may already have a complete spool. Keep it until PSYNC succeeds.
        string replacement = path + "." + Guid.NewGuid().ToString("N");
        var capture = await client.CaptureAsync(replacement, ct);
        try { File.Move(replacement, path, overwrite: true); }
        finally { File.Delete(replacement); }
        return capture;
    }

    private static async Task<BackupManifest> PrepareManifestAsync(ManifestOptions target, CaptureOptions options, CancellationToken ct)
    {
        if (!File.Exists(target.Path))
            return new(ContractVersion, target.BackupUid, target.TargetUid, DateTimeOffset.UtcNow, []);
        var manifest = await ValkeyToolCli.ReadManifestAsync(target.Path, ct);
        if (manifest.BackupUid != target.BackupUid || manifest.TargetUid != target.TargetUid)
            throw new InvalidDataException("Backup or target UID mismatch");

        HashSet<string> keys = [options.ObjectKey];
        HashSet<string> ids = [];
        var assigned = new bool[16384];
        void Assign(IReadOnlyList<SlotRange> slots)
        {
            foreach (var range in slots)
            {
                if (range.Start < 0 || range.End >= assigned.Length || range.Start > range.End)
                    throw new InvalidDataException("Invalid manifest slot range");
                for (int slot = range.Start; slot <= range.End; slot++)
                {
                    if (assigned[slot]) throw new InvalidDataException("Overlapping shard slots");
                    assigned[slot] = true;
                }
            }
        }
        Assign(options.Slots);
        foreach (var shard in manifest.Shards)
        {
            if (!ids.Add(shard.ShardId)) throw new InvalidDataException("Duplicate shard ID");
            if (shard.ShardId == options.ShardId) continue;
            if (!keys.Add(shard.ObjectKey) || Path.Combine(Path.GetDirectoryName(target.Path)!, shard.ObjectKey) == options.RdbPath)
                throw new InvalidDataException("Shard payload path already in use");
            Assign(shard.Slots);
        }
        return manifest with { Shards = manifest.Shards.Where(s => s.ShardId != options.ShardId).ToArray() };
    }

    private static async Task WriteManifestAsync(string path, BackupManifest manifest, CancellationToken ct)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        string temp = path + "." + Guid.NewGuid().ToString("N") + ".partial";
        try
        {
            await using (var file = new FileStream(temp, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                await JsonSerializer.SerializeAsync(file, manifest, ProtocolJsonContext.Default.BackupManifest, ct);
                file.Flush(flushToDisk: true);
            }
            ct.ThrowIfCancellationRequested();
            File.Move(temp, path, overwrite: true);
        }
        finally { File.Delete(temp); }
    }
}
