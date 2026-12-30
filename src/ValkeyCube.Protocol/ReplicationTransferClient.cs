using System.Globalization;
using System.Text;

namespace ValkeyCube.Protocol;

public sealed class ValkeyCredentials(string username, string password)
{
    public string Username { get; } = username;
    public string Password { get; } = password;
}

public sealed record ReplicationTransferOptions(long MaxBytes, TimeSpan IdleTimeout, TimeSpan TotalTimeout)
{
    public string ValkeyVersion { get; init; } = ValkeyToolContract.SupportedValkeyMinimumVersion;
    public ValkeyCredentials? Credentials { get; init; }
    public int MaxKeepalives { get; init; } = 1024;
}

public sealed record ReplicationCapture(string ReplicationId, long Offset, RdbDigest Digest);

public sealed class ReplicationTransferClient(ValkeyClientOptions client, ReplicationTransferOptions options)
{
    public async Task<ReplicationCapture> CaptureAsync(string destination, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(options.MaxKeepalives);
        if (!Version.TryParse(options.ValkeyVersion, out var version) || version.Revision >= 0 ||
            version.Build < 0 || version < Version.Parse(ValkeyToolContract.SupportedValkeyMinimumVersion))
            throw new ArgumentException("Require Valkey 9.2.0 or newer");

        using var total = ValkeyTransport.Deadline(options.TotalTimeout, ct);
        using var idle = ValkeyTransport.Deadline(options.IdleTimeout, total.Token);
        var token = idle.Token;
        string temp = destination + "." + Guid.NewGuid().ToString("N") + ".partial";
        bool created = false;
        try
        {
            using var connection = await ValkeyTransport.ConnectAsync(client, token);
            var stream = connection.Stream;
            void Progress() => idle.CancelAfter(options.IdleTimeout);
            int remainingKeepalives = options.MaxKeepalives;

            async Task<string> Line(bool keepalive = false)
            {
                var bytes = new byte[1024];
                int length = 0;
                while (length < bytes.Length)
                {
                    await stream.ReadExactlyAsync(bytes.AsMemory(length, 1), token);
                    Progress();
                    if (bytes[length] == '\n')
                    {
                        if (length == 0 && keepalive && remainingKeepalives-- > 0) continue;
                        if (length < 2 || bytes[length - 1] != '\r') break;
                        var line = Resp3Codec.Text(bytes.AsSpan(0, length - 1));
                        if (line.StartsWith('-')) throw new Resp3ServerException(new Resp3Value.SimpleError(line[1..]));
                        return line;
                    }
                    if (length > 0 && bytes[length - 1] == '\r') break;
                    length++;
                }
                throw new Resp3ProtocolException("Malformed replication header");
            }

            async Task Ok(params string[] command)
            {
                await Resp3Writer.WriteCommandAsync(stream, Resp3Codec.Arguments(command), token);
                if (await Line() != "+OK") throw new Resp3ProtocolException("Expected replication acknowledgement");
            }

            if (options.Credentials is { } auth) await Ok("AUTH", auth.Username, auth.Password);
            await Ok("REPLCONF", "version", version.ToString());
            await Ok("REPLCONF", "capa", "eof");
            await Ok("REPLCONF", "rdb-only", "1");
            await Resp3Writer.WriteCommandAsync(stream, Resp3Codec.Arguments(["PSYNC", "?", "-1"]), token);
            var sync = (await Line(true)).Split(' ');
            if (sync is not ["+FULLRESYNC", var id, var raw] || !HexId(id) ||
                !long.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out long offset))
                throw new Resp3ProtocolException("Invalid FULLRESYNC");
            string header = await Line(true);
            if (!header.StartsWith("$EOF:", StringComparison.Ordinal) || !HexId(header[5..]))
                throw new Resp3ProtocolException("Expected diskless EOF framing");

            RdbDigest digest;
            await using (var output = new FileStream(temp, FileMode.CreateNew, FileAccess.Write, FileShare.None, 65536, true))
            {
                created = true;
                digest = await RdbValidator.CopyAsync(stream, output, options.MaxBytes,
                    Encoding.ASCII.GetBytes(header[5..]), Progress, token);
                await output.FlushAsync(token);
            }
            token.ThrowIfCancellationRequested();
            File.Move(temp, destination);
            created = false;
            return new(id, offset, digest);
        }
        finally { if (created) File.Delete(temp); }
    }

    private static bool HexId(string value) => value.Length == 40 && value.All(char.IsAsciiHexDigit);
}
