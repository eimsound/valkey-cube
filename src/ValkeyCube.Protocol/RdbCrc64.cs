using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

namespace ValkeyCube.Protocol;

public static class RdbCrc64
{
    private static readonly ulong[] Table = BuildTable();

    private static ulong[] BuildTable()
    {
        var table = new ulong[256];
        for (ulong i = 0; i < 256; i++)
        {
            ulong crc = i;
            for (int bit = 0; bit < 8; bit++)
                crc = (crc >> 1) ^ ((crc & 1) != 0 ? 0x95AC9329AC4BC9B5UL : 0UL);
            table[i] = crc;
        }
        return table;
    }

    public static ulong Compute(ReadOnlySpan<byte> bytes, ulong crc = 0)
    {
        foreach (byte b in bytes) crc = Table[(byte)(crc ^ b)] ^ (crc >> 8);
        return crc;
    }
}

public sealed record RdbDigest(long Length, string Sha256);

/// <summary>Envelope and checksum validation only. Run valkey-check-rdb for the internal object structure.</summary>
public static class RdbValidator
{
    private static readonly byte[] Magic = Encoding.ASCII.GetBytes(ValkeyToolContract.SupportedRdbMagic);

    public static Task<RdbDigest> ValidateAsync(Stream input, long maxBytes, CancellationToken ct = default) =>
        CopyAsync(input, Stream.Null, maxBytes, [], null, ct);

    // Retain the wire marker and the RDB EOF+CRC together. No byte pattern inside a value ends the stream.
    internal static async Task<RdbDigest> CopyAsync(Stream input, Stream output, long maxBytes, byte[] marker,
        Action? progress, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        ulong crc = 0;
        long written = 0;
        int keep = marker.Length + 9;
        int held = 0;
        byte[] buffer = new byte[65536 + keep];
        while (true)
        {
            int request = (int)Math.Min(65536, Math.Min(maxBytes - written, 65536) + marker.Length + 1 - held);
            int read = await input.ReadAsync(buffer.AsMemory(held, request), ct);
            if (read == 0) break;
            progress?.Invoke();
            int total = held + read;
            if (total - marker.Length > maxBytes - written) throw new InvalidDataException("RDB byte limit exceeded");
            held = Math.Min(total, keep);
            int emit = total - held;
            if (emit == 0) continue;
            if (written < Magic.Length)
            {
                var part = Magic.AsSpan((int)written, Math.Min(emit, Magic.Length - (int)written));
                if (!buffer.AsSpan(0, part.Length).SequenceEqual(part)) throw new InvalidDataException("Unsupported RDB magic");
            }
            crc = RdbCrc64.Compute(buffer.AsSpan(0, emit), crc);
            hash.AppendData(buffer, 0, emit);
            await output.WriteAsync(buffer.AsMemory(0, emit), ct);
            written += emit;
            buffer.AsSpan(emit, held).CopyTo(buffer);
        }
        if (held != keep || written < Magic.Length || buffer[0] != 0xff ||
            !buffer.AsSpan(9, marker.Length).SequenceEqual(marker))
            throw new InvalidDataException("Invalid RDB termination");
        crc = RdbCrc64.Compute(buffer.AsSpan(0, 1), crc);
        if (crc == 0 || BinaryPrimitives.ReadUInt64LittleEndian(buffer.AsSpan(1)) != crc)
            throw new InvalidDataException("Invalid RDB CRC64");
        hash.AppendData(buffer, 0, 9);
        await output.WriteAsync(buffer.AsMemory(0, 9), ct);
        return new(written + 9, Convert.ToHexStringLower(hash.GetHashAndReset()));
    }
}
