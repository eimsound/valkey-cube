using System.ComponentModel;
using System.Runtime.InteropServices;
using System.Text;
using ValkeyCube.Protocol;
using static ValkeyCube.Protocol.ValkeyToolContract;

namespace ValkeyCube.Storage;

public static partial class ColdRestoreStager
{
    public static async Task StageAsync(string source, string dataDirectory, bool appendOnly, RdbDigest expected,
        CancellationToken ct = default)
    {
        Directory.CreateDirectory(dataDirectory);
        if (Directory.EnumerateFileSystemEntries(dataDirectory).Any())
            throw new IOException("Cold restore requires an empty data directory");

        string work = Path.Combine(dataDirectory, ".restore-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(work);
        try
        {
            string payload = Path.Combine(work, appendOnly ? AofBaseRdbFileName : RdbFileName);
            await using (var input = File.OpenRead(source))
            await using (var file = new FileStream(payload, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None, 65536, true))
            {
                if (input.Length != expected.Length) throw new InvalidDataException("Unexpected RDB length");
                await input.CopyToAsync(file, ct);
                file.Position = 0;
                var actual = await RdbValidator.ValidateAsync(file, expected.Length, ct);
                if (actual.Length != expected.Length || !actual.Sha256.Equals(expected.Sha256, StringComparison.OrdinalIgnoreCase))
                    throw new InvalidDataException("RDB digest mismatch");
                file.Flush(flushToDisk: true);
            }

            if (appendOnly)
            {
                WriteDurable(Path.Combine(work, AofManifestFileName), $"file {AofBaseRdbFileName} seq 1 type b\n");
                SyncDirectory(work);
            }
            ct.ThrowIfCancellationRequested();
            if (Directory.EnumerateFileSystemEntries(dataDirectory).Any(path => path != work))
                throw new IOException("Data directory changed during restore");
            if (appendOnly) Directory.Move(work, Path.Combine(dataDirectory, AofDirectoryName));
            else File.Move(payload, Path.Combine(dataDirectory, RdbFileName));
        }
        finally
        {
            if (Directory.Exists(work)) Directory.Delete(work, recursive: true);
        }
        SyncDirectory(dataDirectory);
        WriteDurable(Path.Combine(dataDirectory, RestoreMarkerFileName), expected.Sha256 + "\n");
        SyncDirectory(dataDirectory);
    }

    private static void WriteDurable(string path, string text)
    {
        using var output = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None);
        output.Write(Encoding.UTF8.GetBytes(text));
        output.Flush(flushToDisk: true);
    }

    // File.OpenHandle rejects directories. Linux volumes also need fsync on the rename's parent.
    [LibraryImport("libc", EntryPoint = "opendir", SetLastError = true, StringMarshalling = StringMarshalling.Utf8)]
    private static partial nint OpenDirectory(string path);

    [LibraryImport("libc", EntryPoint = "dirfd", SetLastError = true)]
    private static partial int DirectoryFd(nint directory);

    [LibraryImport("libc", EntryPoint = "fsync", SetLastError = true)]
    private static partial int Sync(int fd);

    [LibraryImport("libc", EntryPoint = "closedir", SetLastError = true)]
    private static partial int CloseDirectory(nint directory);

    private static void SyncDirectory(string path)
    {
        if (!OperatingSystem.IsLinux()) return;
        IOException Error(string operation)
        {
            int error = Marshal.GetLastPInvokeError();
            return new IOException($"Restore directory {operation} failed for {path}", new Win32Exception(error));
        }

        nint directory = OpenDirectory(path);
        if (directory == 0) throw Error("opendir");
        IOException? failure = null;
        try
        {
            // The descriptor belongs to DIR and is released by closedir.
            int fd = DirectoryFd(directory);
            if (fd < 0) failure = Error("dirfd");
            else if (Sync(fd) < 0) failure = Error("fsync");
        }
        finally
        {
            if (CloseDirectory(directory) < 0) failure ??= Error("closedir");
        }
        if (failure != null) throw failure;
    }
}
