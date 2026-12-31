using System.Buffers;
using System.Globalization;
using System.IO.Pipelines;
using System.Numerics;
using System.Text;

namespace ValkeyCube.Protocol;

public abstract record Resp3Value
{
    private Resp3Value() { }
    public sealed record SimpleString(string Value) : Resp3Value;
    public sealed record SimpleError(string Message) : Resp3Value;
    public sealed record BlobError(ReadOnlyMemory<byte> Payload) : Resp3Value;
    public sealed record Integer(long Value) : Resp3Value;
    public sealed record Double(double Value) : Resp3Value;
    public sealed record BigNumber(BigInteger Value) : Resp3Value;
    public sealed record Boolean(bool Value) : Resp3Value;
    public sealed record Null : Resp3Value;
    public sealed record BulkString(ReadOnlyMemory<byte> Payload) : Resp3Value;
    public sealed record VerbatimString(string Format, ReadOnlyMemory<byte> Payload) : Resp3Value;
    public sealed record Array(IReadOnlyList<Resp3Value> Items) : Resp3Value;
    public sealed record Map(IReadOnlyList<KeyValuePair<Resp3Value, Resp3Value>> Pairs) : Resp3Value;
    public sealed record Set(IReadOnlyList<Resp3Value> Items) : Resp3Value;
    public sealed record Attributed(IReadOnlyList<KeyValuePair<Resp3Value, Resp3Value>> Attributes, Resp3Value Value) : Resp3Value;
    public sealed record Push(IReadOnlyList<Resp3Value> Items) : Resp3Value;

    public Resp3Value Unwrap() => this is Attributed a ? a.Value.Unwrap() : this;
}

public sealed record Resp3Limits(int MaxFrameBytes = 16 * 1024 * 1024, int MaxLineBytes = 65536,
    int MaxDepth = 32, int MaxAggregateElements = 65536, int MaxMapPairs = 16384);

public sealed class Resp3ProtocolException(string message, Exception? inner = null) : IOException(message, inner);
public sealed class Resp3ServerException(Resp3Value error) : Exception(error.Unwrap() switch
{
    Resp3Value.SimpleError e => e.Message,
    Resp3Value.BlobError b => Encoding.UTF8.GetString(b.Payload.Span),
    _ => "Unexpected server error"
})
{
    public Resp3Value Error { get; } = error;

    public bool IsNoSuchUser(string username) =>
        Message == "ERR No such user" || Message == $"ERR No such user '{username}'";
}

public static class Resp3Codec
{
    internal static readonly UTF8Encoding Utf8 = new(false, true);

    internal static string Text(ReadOnlySpan<byte> bytes)
    {
        try { return Utf8.GetString(bytes); }
        catch (DecoderFallbackException e) { throw new Resp3ProtocolException("Invalid UTF-8 text", e); }
    }

    internal static ReadOnlyMemory<byte>[] Arguments(IEnumerable<string> args) =>
        args.Select(x => (ReadOnlyMemory<byte>)Utf8.GetBytes(x)).ToArray();
}

/// <summary>Consumes exactly one value per read. The caller owns and completes the pipe.</summary>
public sealed class Resp3Reader
{
    private readonly PipeReader input;
    private readonly Resp3Limits limits;
    private readonly ArrayBufferWriter<byte> line = new();
    private int remaining;
    internal bool RejectPush { get; init; }

    public Resp3Reader(PipeReader input, Resp3Limits? limits = null)
    {
        this.input = input;
        this.limits = limits ?? new();
        if (this.limits is { MaxDepth: < 0 or > 128 } or { MaxFrameBytes: <= 0 } or { MaxLineBytes: <= 0 }
            or { MaxAggregateElements: < 0 } or { MaxMapPairs: < 0 })
            throw new ArgumentOutOfRangeException(nameof(limits));
    }

    public ValueTask<Resp3Value> ReadAsync(CancellationToken cancellationToken = default)
    {
        remaining = limits.MaxFrameBytes;
        return ParseAsync(0, cancellationToken);
    }

    private void Charge(long bytes)
    {
        if (bytes > remaining) throw new Resp3ProtocolException("Frame too large");
        remaining -= (int)bytes;
    }

    private async ValueTask<ReadOnlySequence<byte>> BufferAsync(CancellationToken ct)
    {
        var result = await input.ReadAsync(ct);
        if (result.IsCanceled || result.Buffer.IsEmpty)
        {
            input.AdvanceTo(result.Buffer.Start);
            if (result.IsCanceled) throw new OperationCanceledException(ct);
            throw new Resp3ProtocolException("Unexpected end of frame", new EndOfStreamException());
        }
        return result.Buffer;
    }

    private async ValueTask<string> HeaderAsync(CancellationToken ct)
    {
        line.Clear();
        while (true)
        {
            var buffer = await BufferAsync(ct);
            var lf = buffer.PositionOf((byte)'\n');
            var part = lf.HasValue ? buffer.Slice(0, lf.Value) : buffer;
            var end = lf.HasValue ? buffer.GetPosition(1, lf.Value) : buffer.End;
            try
            {
                Charge(part.Length + (lf.HasValue ? 1 : 0));
                if (line.WrittenCount + part.Length > (long)limits.MaxLineBytes + 1)
                    throw new Resp3ProtocolException("Line too long");
                foreach (var segment in part) line.Write(segment.Span);
            }
            finally { input.AdvanceTo(end); }
            if (!lf.HasValue) continue;
            var bytes = line.WrittenSpan;
            if (bytes.Length < 2 || bytes[^1] != '\r' || bytes[..^1].Contains((byte)'\r'))
                throw new Resp3ProtocolException("Malformed RESP line");
            return Resp3Codec.Text(bytes[..^1]);
        }
    }

    private async ValueTask<Resp3Value> ParseAsync(int depth, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        if (depth > limits.MaxDepth) throw new Resp3ProtocolException("Nesting limit exceeded");
        string header = await HeaderAsync(ct);
        char prefix = header[0];
        string s = header[1..];
        switch (prefix)
        {
            case '+': return new Resp3Value.SimpleString(s);
            case '-': return new Resp3Value.SimpleError(s);
            case '_' when s.Length == 0: return new Resp3Value.Null();
            case '#' when s is "t" or "f": return new Resp3Value.Boolean(s == "t");
            case ':' when SignedDigits(s) && long.TryParse(s, CultureInfo.InvariantCulture, out var n):
                return new Resp3Value.Integer(n);
            case '(' when SignedDigits(s):
                return new Resp3Value.BigNumber(BigInteger.Parse(s, CultureInfo.InvariantCulture));
            case ',':
                return new Resp3Value.Double(s switch
                {
                    "inf" => double.PositiveInfinity,
                    "-inf" => double.NegativeInfinity,
                    "nan" => double.NaN,
                    _ when s.Length > 0 && !s.AsSpan().ContainsAnyExcept("0123456789-+.eE") &&
                        double.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out var d) && double.IsFinite(d) => d,
                    _ => throw new Resp3ProtocolException("Invalid double")
                });
            case '$' or '!' or '=':
                int size = Length(s);
                Charge(size + 2L);
                var body = new byte[size + 2];
                try { await input.AsStream(leaveOpen: true).ReadExactlyAsync(body, ct); }
                catch (EndOfStreamException e) { throw new Resp3ProtocolException("Truncated blob", e); }
                if (body[^2] != '\r' || body[^1] != '\n') throw new Resp3ProtocolException("Invalid blob delimiter");
                return prefix switch
                {
                    '$' => new Resp3Value.BulkString(body.AsMemory(0, size)),
                    '!' => new Resp3Value.BlobError(body.AsMemory(0, size)),
                    '=' when size >= 4 && body[3] == ':' && Ascii.IsValid(body.AsSpan(0, 3)) =>
                        new Resp3Value.VerbatimString(Encoding.ASCII.GetString(body, 0, 3), body.AsMemory(4, size - 4)),
                    _ => throw new Resp3ProtocolException("Invalid verbatim format")
                };
            case '%' or '|':
                int pairs = Length(s);
                if (pairs > limits.MaxMapPairs || pairs > remaining / 6) throw new Resp3ProtocolException("Map too large");
                List<KeyValuePair<Resp3Value, Resp3Value>> map = [];
                for (int i = 0; i < pairs; i++)
                    map.Add(new(await ParseAsync(depth + 1, ct), await ParseAsync(depth + 1, ct)));
                if (prefix == '|') return new Resp3Value.Attributed(map, await ParseAsync(depth + 1, ct));
                return new Resp3Value.Map(map);
            case '>' when RejectPush: throw new Resp3ProtocolException("Unsolicited push");
            case '*' or '~' or '>':
                int count = Length(s);
                if (count > limits.MaxAggregateElements || count > remaining / 3) throw new Resp3ProtocolException("Aggregate too large");
                List<Resp3Value> items = [];
                for (int i = 0; i < count; i++) items.Add(await ParseAsync(depth + 1, ct));
                return prefix switch
                {
                    '*' => new Resp3Value.Array(items),
                    '~' => new Resp3Value.Set(items),
                    _ => new Resp3Value.Push(items)
                };
            default: throw new Resp3ProtocolException("Unknown prefix or malformed scalar");
        }
    }

    private static bool SignedDigits(string value)
    {
        var digits = value.AsSpan();
        if (digits is ['+' or '-', ..]) digits = digits[1..];
        return !digits.IsEmpty && !digits.ContainsAnyExceptInRange('0', '9');
    }

    private static int Length(string s) =>
        s.Length > 0 && !s.AsSpan().ContainsAnyExceptInRange('0', '9') &&
        int.TryParse(s, NumberStyles.None, CultureInfo.InvariantCulture, out var n)
            ? n : throw new Resp3ProtocolException("Expected fixed nonnegative length");
}

public static class Resp3Writer
{
    public static async ValueTask WriteCommandAsync(Stream stream, IReadOnlyList<ReadOnlyMemory<byte>> args, CancellationToken ct = default)
    {
        await WriteFrameAsync(stream, args, ct);
        await stream.FlushAsync(ct);
    }

    internal static async ValueTask WriteFrameAsync(Stream stream, IReadOnlyList<ReadOnlyMemory<byte>> args, CancellationToken ct, Action? beforeWrite = null)
    {
        if (args.Count == 0) throw new ArgumentException("Empty command", nameof(args));
        int capacity = 16;
        foreach (var arg in args) capacity = checked(capacity + 16 + arg.Length);
        byte[] buffer = ArrayPool<byte>.Shared.Rent(capacity);
        try
        {
            int offset = 0;
            void Header(byte prefix, int size)
            {
                buffer[offset++] = prefix;
                if (!size.TryFormat(buffer.AsSpan(offset), out int written, provider: CultureInfo.InvariantCulture))
                    throw new InvalidOperationException();
                offset += written;
                buffer[offset++] = 13;
                buffer[offset++] = 10;
            }
            Header((byte)'*', args.Count);
            foreach (var arg in args)
            {
                Header((byte)'$', arg.Length);
                arg.Span.CopyTo(buffer.AsSpan(offset));
                offset += arg.Length;
                buffer[offset++] = 13;
                buffer[offset++] = 10;
            }
            var frame = buffer.AsMemory(0, offset);
            ct.ThrowIfCancellationRequested();
            beforeWrite?.Invoke();
            await stream.WriteAsync(frame, ct);
        }
        finally { ArrayPool<byte>.Shared.Return(buffer, clearArray: true); }
    }
}
