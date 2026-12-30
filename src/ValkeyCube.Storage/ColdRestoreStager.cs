using System.ComponentModel;
using System.Runtime.InteropServices;
using System.Text;
using Microsoft.Win32.SafeHandles;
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
    [LibraryImport("libc", EntryPoint = "open", SetLastError = true, StringMarshalling = StringMarshalling.Utf8)]
    private static partial int OpenDirectory(string path, int flags);

    private static void SyncDirectory(string path)
    {
        if (!OperatingSystem.IsLinux()) return;
        const int DirectoryOnly = 0x10000;
        const int CloseOnExec = 0x80000;
        int fd = OpenDirectory(path, DirectoryOnly | CloseOnExec);
        if (fd < 0) throw new IOException("Cannot open restore directory", new Win32Exception(Marshal.GetLastPInvokeError()));
        using var handle = new SafeFileHandle(fd, ownsHandle: true);
        RandomAccess.FlushToDisk(handle);
    }
}
