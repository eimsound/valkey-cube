using System.Globalization;
using System.Net;
using static ValkeyCube.Protocol.ValkeyReplies;

namespace ValkeyCube.Protocol;

public sealed record HelloInfo(string Server, Version Version, long Id, string Mode, string? Role);
public sealed record ServerInfo(Version Version, string RunId, string Mode, long UptimeSeconds);
public sealed record ReplicationPeerStatus(ValkeyEndpoint Endpoint, string State, long? Offset, long? LagSeconds);
public sealed record ReplicationInfo(string Role, string ReplicationId, long PrimaryOffset, long? ReplicaOffset,
    string? PrimaryLinkStatus, long ConnectedReplicas, bool? SyncInProgress,
    ValkeyEndpoint? PrimaryEndpoint, long? PrimaryLastIoSecondsAgo, long? PrimaryLinkDownSinceSeconds,
    IReadOnlyList<ReplicationPeerStatus> ConnectedReplicaPeers)
{
    public string? SecondaryReplicationId { get; init; }
    public long? SecondReplicationOffset { get; init; }

    // PSYNC asks for the next byte. The secondary history therefore ends
    // one byte before second_repl_offset, both on promotion and on RDB load.
    private static bool Valid(string? id) => id is { Length: 40 } && id.All(char.IsAsciiHexDigit) && id.Any(c => c != '0');

    private bool Covers(string? id, long offset) =>
        Valid(id) && offset >= 0 && offset <= PrimaryOffset &&
        (ReplicationId == id || SecondaryReplicationId == id && offset < SecondReplicationOffset);

    public bool ContainsHistoryOf(ReplicationInfo candidate) =>
        Covers(candidate.ReplicationId, candidate.PrimaryOffset) ||
        candidate.PrimaryOffset >= 0 && candidate.SecondReplicationOffset - 1 == candidate.PrimaryOffset &&
        Covers(candidate.SecondaryReplicationId, candidate.PrimaryOffset);
}
public sealed record PersistenceInfo(bool Loading, bool AofEnabled, bool Saving, bool Rewriting, string LastSaveStatus, string LastAofWriteStatus);
public sealed record TlsInfo(string? ServerSerial, long? ServerExpiresInSeconds, string? ClientSerial, string? CaSerial);
public sealed record SentinelInfo(long Masters, bool Tilt, long? TiltSinceSeconds, long RunningScripts);
public sealed record AclUserInfo(bool Enabled, IReadOnlyList<string> Flags, IReadOnlyList<string> PasswordHashes,
    string Commands, string Keys, string Channels, IReadOnlyList<IReadOnlyDictionary<string, string>> Selectors);
public sealed record MemoryInfo(long UsedMemory, long UsedMemoryRss, long? MaxMemory);
public sealed record ValkeyInfo(IReadOnlyDictionary<string, IReadOnlyDictionary<string, string>> Sections)
{
    // DBSIZE covers only the selected database.
    public bool KeyspaceEmpty => Section("Keyspace").Count == 0;

    public ServerInfo Server
    {
        get
        {
            var s = Section("Server");
            return new(CheckVersion(Field(s, "valkey_version")), Field(s, "run_id"), Field(s, "server_mode"), Numeric(s, "uptime_in_seconds"));
        }
    }

    public ReplicationInfo Replication
    {
        get
        {
            var s = Section("Replication");
            string role = Field(s, "role");
            var primary = role == "slave" && s.TryGetValue("master_host", out var host) && host.Length > 0
                && s.TryGetValue("master_port", out var port) ? new ValkeyEndpoint(host, ParseInt(port)) : null;
            long count = Numeric(s, "connected_slaves");
            List<ReplicationPeerStatus> peers = [];
            for (int i = 0; i < count; i++)
                peers.Add(ParsePeer(Field(s, "slave" + Number(i))));
            return new(role, Field(s, "master_replid"), Numeric(s, "master_repl_offset"),
                OptionalNumber(s, "slave_repl_offset"), s.GetValueOrDefault("master_link_status"), count,
                s.ContainsKey("master_sync_in_progress") ? Flag(s, "master_sync_in_progress") : null,
                primary, OptionalNumber(s, "master_last_io_seconds_ago"), OptionalNumber(s, "master_link_down_since_seconds"), peers)
            {
                SecondaryReplicationId = s.GetValueOrDefault("master_replid2"),
                SecondReplicationOffset = OptionalNumber(s, "second_repl_offset")
            };
        }
    }

    private static long? OptionalNumber(IReadOnlyDictionary<string, string> fields, string key) =>
        fields.TryGetValue(key, out var value) ? ParseLong(value) switch { -1 => null, var n => n } : null;

    private static ReplicationPeerStatus ParsePeer(string text)
    {
        Dictionary<string, string> fields = [];
        foreach (string part in text.Split(','))
        {
            int separator = part.IndexOf('=');
            if (separator <= 0 || !fields.TryAdd(part[..separator], part[(separator + 1)..]))
                throw Invalid("replication peer");
        }
        return new(new(Field(fields, "ip"), ParseInt(Field(fields, "port"))), Field(fields, "state"),
            Numeric(fields, "offset") switch { -1 => null, var n => n },
            Numeric(fields, "lag") switch { < 0 => null, var n => n });
    }

    public SentinelInfo? Sentinel
    {
        get
        {
            if (!Sections.TryGetValue("Sentinel", out var s)) return null;
            bool tilt = Flag(s, "sentinel_tilt");
            return new(Numeric(s, "sentinel_masters"), tilt, tilt ? OptionalNumber(s, "sentinel_tilt_since_seconds") : null,
                Numeric(s, "sentinel_running_scripts"));
        }
    }

    public PersistenceInfo Persistence
    {
        get
        {
            var s = Section("Persistence");
            return new(Flag(s, "loading"), Flag(s, "aof_enabled"), Flag(s, "rdb_bgsave_in_progress"),
                Flag(s, "aof_rewrite_in_progress"), Field(s, "rdb_last_bgsave_status"), Field(s, "aof_last_write_status"));
        }
    }

    public TlsInfo? Tls
    {
        get
        {
            if (!Sections.TryGetValue("TLS", out var s)) return null;
            string? Serial(string key) => s.TryGetValue(key, out var value) && value.Length > 0 &&
                !value.Equals("none", StringComparison.OrdinalIgnoreCase) ? value : null;
            string? server = Serial("tls_server_cert_serial");
            string? client = Serial("tls_client_cert_serial");
            string? ca = Serial("tls_ca_cert_serial");
            if (server == null && client == null && ca == null) return null;
            return new(server, server == null ? null : Numeric(s, "tls_server_cert_expires_in_seconds"), client, ca);
        }
    }

    public MemoryInfo Memory
    {
        get
        {
            var s = Section("Memory");
            return new(Numeric(s, "used_memory"), Numeric(s, "used_memory_rss"), Numeric(s, "maxmemory") switch { 0 => null, var n => n });
        }
    }

    private IReadOnlyDictionary<string, string> Section(string name) =>
        Sections.TryGetValue(name, out var section) ? section : throw Invalid(name);

    private static bool Flag(IReadOnlyDictionary<string, string> s, string key) =>
        Field(s, key) switch { "1" => true, "0" => false, _ => throw Invalid(key) };

    public static ValkeyInfo Parse(string text)
    {
        Dictionary<string, IReadOnlyDictionary<string, string>> sections = new(StringComparer.OrdinalIgnoreCase);
        Dictionary<string, string>? fields = null;
        foreach (string line in Lines(text))
        {
            if (line.StartsWith("# ", StringComparison.Ordinal))
            {
                fields = new();
                if (!sections.TryAdd(line[2..], fields)) throw Invalid("INFO section");
            }
            else if (fields == null || !AddField(fields, line)) throw Invalid("INFO field");
        }
        return new(sections);
    }
}

public sealed record ReplicaStatus(ValkeyEndpoint Endpoint, long Offset);
public abstract record RoleInfo
{
    public sealed record Primary(long Offset, IReadOnlyList<ReplicaStatus> Replicas) : RoleInfo;
    public sealed record Replica(ValkeyEndpoint PrimaryEndpoint, string State, long? Offset) : RoleInfo;
    public sealed record Sentinel(IReadOnlyList<string> Monitored) : RoleInfo;
}

public readonly record struct SlotRange(int Start, int End)
{
    internal SlotRange Checked() => Start >= 0 && End >= Start && End <= 16383 ? this : throw Invalid("slot range");
}
public sealed record ClusterInfo(string State, long SlotsAssigned, long SlotsOk, long SlotsFail, long CurrentEpoch,
    IReadOnlyDictionary<string, string> Fields)
{
    private long? Counter(string name) => Fields.TryGetValue(name, out var text) &&
        long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var n) ? n : null;

    public long? SlotsPFail => Counter("cluster_slots_pfail");
    public long? NodesPFail => Counter("cluster_nodes_pfail");
    public long? NodesFail => Counter("cluster_nodes_fail");
    public long? KnownNodes => Counter("cluster_known_nodes");
    public long? Size => Counter("cluster_size");
    public long? MyEpoch => Counter("cluster_my_epoch");
    public string? ConfigSaveStatus => Fields.GetValueOrDefault("cluster_config_save_status");
}

public sealed record ClusterNodeAddress(IPAddress Ip, int Port, int BusPort)
{
    public ValkeyEndpoint Endpoint => new(Ip.ToString(), Port);

    // NODES uses ip:port@bus-port[,hostname,...], including unbracketed IPv6.
    internal static ClusterNodeAddress? Parse(string address)
    {
        var host = address.AsSpan();
        if (host.IndexOf(',') is >= 0 and var comma) host = host[..comma];
        int colon = host.LastIndexOf(':');
        int at = host.IndexOf('@');
        return colon > 0 && at > colon && IPAddress.TryParse(host[..colon], out var ip) &&
            int.TryParse(host[(colon + 1)..at], NumberStyles.None, CultureInfo.InvariantCulture, out var port) &&
            int.TryParse(host[(at + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out var bus) &&
            port is > 0 and <= 65535 && bus is > 0 and <= 65535 ? new(ip, port, bus) : null;
    }
}

public sealed record ClusterNode(string Id, string Address, string[] Flags, string? PrimaryId, long Epoch, string LinkState,
    IReadOnlyList<SlotRange> Slots, IReadOnlyList<string> Transitions)
{
    public ClusterNodeAddress? NumericAddress => ClusterNodeAddress.Parse(Address);
}
public sealed record ShardNode(string Id, string Role, string? Ip, int? Port, int? TlsPort, string Health,
    long ReplicationOffset, string? Endpoint, string? Hostname);
public sealed record ClusterShard(string Id, IReadOnlyList<SlotRange> Slots, IReadOnlyList<ShardNode> Nodes);
public sealed record SlotMigration(string Name, string Operation, IReadOnlyList<SlotRange> SlotRanges, string? SourceNode,
    string? TargetNode, string State, string? Message, IReadOnlyDictionary<string, string> Fields)
{
    public bool IsTerminal => State.ToLowerInvariant() is "completed" or "failed" or "canceled" or "cancelled" or "success";
}
public sealed record SentinelInstance(string Name, ValkeyEndpoint Endpoint, string[] Flags, IReadOnlyDictionary<string, string> Fields);

internal static class ValkeyReplies
{
    internal static Resp3ProtocolException Invalid(string field) => new($"Malformed or missing {field}");
    internal static string[] Lines(string text) => text.Split(["\r\n", "\n"], StringSplitOptions.RemoveEmptyEntries);
    internal static bool AddField(Dictionary<string, string> fields, string line)
    {
        int pos = line.IndexOf(':');
        return pos > 0 && fields.TryAdd(line[..pos], line[(pos + 1)..]);
    }

    internal static Version CheckVersion(string s) =>
        Version.TryParse(s, out var v) && v >= Version.Parse(ValkeyToolContract.SupportedValkeyMinimumVersion)
        ? v : throw Invalid("Valkey 9.2+ version");

    internal static string Text(Resp3Value value) => value.Unwrap() switch
    {
        Resp3Value.SimpleString s => s.Value,
        Resp3Value.BulkString b => Resp3Codec.Text(b.Payload.Span),
        Resp3Value.VerbatimString { Format: "txt" } v => Resp3Codec.Text(v.Payload.Span),
        Resp3Value.Integer i => Number(i.Value),
        _ => throw Invalid("text reply")
    };

    internal static string Number(long value) => value.ToString(CultureInfo.InvariantCulture);
    internal static long ParseLong(string s) => long.TryParse(s, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long value)
        ? value : throw Invalid("number");
    internal static int ParseInt(string s) => int.TryParse(s, NumberStyles.None, CultureInfo.InvariantCulture, out int n) ? n : throw Invalid("integer");
    internal static string Field(IReadOnlyDictionary<string, string> fields, string key) =>
        fields.TryGetValue(key, out var s) ? s : throw Invalid(key);
    internal static long Numeric(IReadOnlyDictionary<string, string> fields, string key) => ParseLong(Field(fields, key));
    internal static IReadOnlyList<Resp3Value> Items(Resp3Value v) =>
        v.Unwrap() is Resp3Value.Array a ? a.Items : throw Invalid("array");
    internal static Dictionary<string, Resp3Value> Map(Resp3Value v)
    {
        if (v.Unwrap() is not Resp3Value.Map m) throw Invalid("map");
        Dictionary<string, Resp3Value> result = [];
        foreach (var pair in m.Pairs)
            if (!result.TryAdd(Text(pair.Key), pair.Value)) throw Invalid("duplicate field");
        return result;
    }

    internal static Dictionary<string, string> Fields(Resp3Value v) => Map(v).ToDictionary(x => x.Key, x => Text(x.Value));
    internal static ValkeyEndpoint Address(Resp3Value host, Resp3Value port) => new(Text(host), ParseInt(Text(port)));

    internal static AclUserInfo? ParseAclUser(Resp3Value reply)
    {
        if (reply.Unwrap() is Resp3Value.Null) return null;
        var fields = Map(reply);
        Resp3Value Get(string key) => fields.GetValueOrDefault(key)?.Unwrap() ?? throw Invalid(key);
        var values = Get("flags");
        var flags = (values is Resp3Value.Set set ? set.Items : Items(values)).Select(Text).ToArray();
        var hashes = Items(Get("passwords")).Select(Text).ToArray();
        if (hashes.Any(h => h.Length != 64 || !h.All(char.IsAsciiHexDigit))) throw Invalid("ACL password hash");
        return new(flags.Contains("on"), flags, hashes, Text(Get("commands")), Text(Get("keys")),
            Text(Get("channels")), Items(Get("selectors")).Select(Fields).ToArray());
    }

    internal static RoleInfo ParseRole(Resp3Value reply)
    {
        var args = Items(reply);
        if (args.Count == 0) throw Invalid("ROLE");
        return Text(args[0]) switch
        {
            "master" when args.Count == 3 => new RoleInfo.Primary(ParseLong(Text(args[1])), Items(args[2]).Select(x =>
                Items(x) is [var host, var port, var offset] ? new ReplicaStatus(Address(host, port), ParseLong(Text(offset))) :
                    throw Invalid("replica")).ToArray()),
            "slave" or "replica" when args.Count == 5 =>
                new RoleInfo.Replica(Address(args[1], args[2]), Text(args[3]), ParseLong(Text(args[4])) switch { -1 => null, var offset => offset }),
            "sentinel" when args.Count == 2 => new RoleInfo.Sentinel(Items(args[1]).Select(Text).ToArray()),
            _ => throw Invalid("ROLE")
        };
    }

    internal static ClusterNode ParseNode(string line)
    {
        string[] parts = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 8) throw Invalid("CLUSTER NODES");
        List<SlotRange> slots = [];
        List<string> transitions = [];
        foreach (string part in parts.Skip(8))
        {
            if (part.StartsWith('[') && part.EndsWith(']')) { transitions.Add(part); continue; }
            slots.Add(ParseSlotRange(part));
        }
        return new(parts[0], parts[1], parts[2].Split(','), parts[3] == "-" ? null : parts[3],
            ParseLong(parts[6]), parts[7], slots, transitions);
    }

    private static SlotRange ParseSlotRange(string part)
    {
        var range = part.Split('-');
        if (range.Length > 2) throw Invalid("slot");
        return new SlotRange(ParseInt(range[0]), ParseInt(range[^1])).Checked();
    }

    internal static SlotMigration ParseMigration(Resp3Value value)
    {
        var f = Fields(value);
        var ranges = Field(f, "slot_ranges").Split([' ', ','], StringSplitOptions.RemoveEmptyEntries)
            .Select(ParseSlotRange).ToArray();
        string message = Field(f, "message");
        // A replica following an importing primary reports the migration without either node ID.
        var operation = Field(f, "operation");
        bool replicaImport = operation.Equals("import", StringComparison.OrdinalIgnoreCase) &&
            !f.ContainsKey("source_node") && !f.ContainsKey("target_node");
        return new(Field(f, "name"), operation, ranges, replicaImport ? null : Field(f, "source_node"),
            replicaImport ? null : Field(f, "target_node"), Field(f, "state"), message.Length == 0 ? null : message, f);
    }

    internal static ClusterShard ParseShard(Resp3Value value)
    {
        var fields = Map(value);
        Resp3Value Get(string key) => fields.GetValueOrDefault(key) ?? throw Invalid(key);
        var args = Items(Get("slots"));
        if (args.Count % 2 != 0) throw Invalid("slots");
        List<SlotRange> slots = [];
        for (int i = 0; i < args.Count; i += 2)
            slots.Add(new SlotRange(ParseInt(Text(args[i])), ParseInt(Text(args[i + 1]))).Checked());
        return new(Text(Get("id")), slots, Items(Get("nodes")).Select(node =>
        {
            var n = Map(node);
            string Required(string key) => Text(n.GetValueOrDefault(key) ?? throw Invalid(key));
            int? Port(string key) => n.TryGetValue(key, out var port) ? ParseInt(Text(port)) : null;
            string? Optional(string key) => n.GetValueOrDefault(key)?.Unwrap() switch
            {
                null or Resp3Value.Null => null,
                var item => Text(item) is { Length: > 0 } text ? text : null
            };
            return new ShardNode(Required("id"), Required("role"), Optional("ip"), Port("port"), Port("tls-port"),
                Required("health"), ParseLong(Required("replication-offset")), Optional("endpoint"), Optional("hostname"));
        }).ToArray());
    }

    internal static SentinelInstance ParseSentinel(Resp3Value value)
    {
        var f = Fields(value);
        return new(Field(f, "name"), new(Field(f, "ip"), ParseInt(Field(f, "port"))), Field(f, "flags").Split(','), f);
    }
}
