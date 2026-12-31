using System.Net;
using static ValkeyCube.Protocol.ValkeyReplies;

namespace ValkeyCube.Protocol;

public static class ValkeyCommands
{
    private static string Required(string value, [System.Runtime.CompilerServices.CallerArgumentExpression(nameof(value))] string? name = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, name);
        return value;
    }

    private static async Task<string> Send(ValkeyClient client, CancellationToken ct, params string[] command) =>
        Text(await client.ExecuteAsync(command, ct));

    private static async Task Ok(ValkeyClient client, CancellationToken ct, params string[] command)
    {
        if (await Send(client, ct, command) != "OK") throw Invalid("OK response");
    }

    public static async Task<HelloInfo> Hello3Async(this ValkeyClient client, ValkeyCredentials? auth = null, CancellationToken ct = default)
    {
        string[] command = auth == null ? ["HELLO", "3"] : ["HELLO", "3", "AUTH", auth.Username, auth.Password];
        var reply = Map(await client.ExecuteAsync(command, ct));
        string Get(string key) => Text(reply.GetValueOrDefault(key) ?? throw Invalid(key));
        if (Get("proto") != "3" || Get("server") != "valkey") throw Invalid("Valkey RESP3 handshake");
        string mode = Get("mode");
        return new(Get("server"), CheckVersion(Get("version")), ParseLong(Get("id")), mode,
            mode == "sentinel" && !reply.ContainsKey("role") ? null : Get("role"));
    }

    public static Task<string> PingAsync(this ValkeyClient client, CancellationToken ct = default) => Send(client, ct, "PING");

    public static async Task<ValkeyInfo> InfoAsync(this ValkeyClient client, string? section = null, CancellationToken ct = default) =>
        ValkeyInfo.Parse(await Send(client, ct, section == null ? ["INFO"] : ["INFO", section]));

    public static async Task<RoleInfo> RoleAsync(this ValkeyClient client, CancellationToken ct = default) =>
        ParseRole(await client.ExecuteAsync(["ROLE"], ct));

    public static async Task<long> ClientKillUserAsync(this ValkeyClient client, string username, CancellationToken ct = default) =>
        (await client.ExecuteAsync(["CLIENT", "KILL", "USER", Required(username)], ct)).Unwrap()
            is Resp3Value.Integer { Value: >= 0 } count ? count.Value : throw Invalid("CLIENT KILL count");

    public static async Task<bool> ClientHasUserAsync(this ValkeyClient client, string username, CancellationToken ct = default)
    {
        Required(username);
        var rows = Lines(await Send(client, ct, "CLIENT", "LIST"));
        // An unfiltered list includes the querying connection. An empty or
        // unparseable reply cannot prove that all sessions are gone.
        if (rows.Length == 0) throw Invalid("CLIENT LIST");
        foreach (var row in rows)
        {
            bool identified = false;
            string? user = null;
            foreach (var field in row.Split(' ', StringSplitOptions.RemoveEmptyEntries))
            {
                if (field.IndexOf('=') <= 0) throw Invalid("CLIENT LIST field");
                if (field.StartsWith("id=", StringComparison.Ordinal))
                {
                    if (identified || ParseLong(field["id=".Length..]) < 0) throw Invalid("CLIENT LIST id");
                    identified = true;
                }
                else if (field.StartsWith("user=", StringComparison.Ordinal))
                {
                    if (user != null) throw Invalid("duplicate CLIENT LIST user");
                    user = field["user=".Length..];
                }
            }
            if (!identified || string.IsNullOrEmpty(user) || user.Any(char.IsControl)) throw Invalid("CLIENT LIST row");
            if (user == username) return true;
        }
        return false;
    }

    public static async Task<AclUserInfo?> AclGetUserAsync(this ValkeyClient client, string username, CancellationToken ct = default) =>
        ParseAclUser(await client.ExecuteAsync(["ACL", "GETUSER", Required(username)], ct));

    public static Task<string> AclDigestAsync(this ValkeyClient client, CancellationToken ct = default) => Send(client, ct, "ACL", "DIGEST");
    public static Task AclLoadAsync(this ValkeyClient client, CancellationToken ct = default) => Ok(client, ct, "ACL", "LOAD");
    public static Task AclSetUserAsync(this ValkeyClient client, string user, IEnumerable<string> rules, CancellationToken ct = default) =>
        Ok(client, ct, ["ACL", "SETUSER", Required(user), .. rules]);
    public static async Task<long> AclDelUserAsync(this ValkeyClient client, string user, CancellationToken ct = default) =>
        ParseLong(await Send(client, ct, "ACL", "DELUSER", Required(user)));
    public static async Task<string[]> AclUsersAsync(this ValkeyClient client, CancellationToken ct = default) =>
        Items(await client.ExecuteAsync(["ACL", "USERS"], ct)).Select(Text).ToArray();

    public static async Task<IReadOnlyDictionary<string, string>> ConfigGetAsync(this ValkeyClient client, string pattern, CancellationToken ct = default) =>
        Fields(await client.ExecuteAsync(["CONFIG", "GET", pattern], ct));
    public static Task ConfigSetAsync(this ValkeyClient client, string key, string value, CancellationToken ct = default) =>
        Ok(client, ct, "CONFIG", "SET", key, value);
    public static Task ConfigRewriteAsync(this ValkeyClient client, CancellationToken ct = default) => Ok(client, ct, "CONFIG", "REWRITE");
    public static Task ReplicaOfAsync(this ValkeyClient client, ValkeyEndpoint? primary, CancellationToken ct = default) =>
        primary == null ? Ok(client, ct, "REPLICAOF", "NO", "ONE") : Ok(client, ct, "REPLICAOF", primary.Host, Number(primary.Port));

    public static async Task<ClusterInfo> ClusterInfoAsync(this ValkeyClient client, CancellationToken ct = default)
    {
        Dictionary<string, string> f = [];
        foreach (string line in Lines(await Send(client, ct, "CLUSTER", "INFO")))
            if (!AddField(f, line)) throw Invalid("CLUSTER INFO");
        return new(Field(f, "cluster_state"), Numeric(f, "cluster_slots_assigned"), Numeric(f, "cluster_slots_ok"),
            Numeric(f, "cluster_slots_fail"), Numeric(f, "cluster_current_epoch"), f);
    }

    public static Task<string> ClusterMyIdAsync(this ValkeyClient client, CancellationToken ct = default) => Send(client, ct, "CLUSTER", "MYID");
    public static async Task<ClusterNode[]> ClusterNodesAsync(this ValkeyClient client, CancellationToken ct = default) =>
        Lines(await Send(client, ct, "CLUSTER", "NODES")).Select(ParseNode).ToArray();
    public static async Task<ClusterShard[]> ClusterShardsAsync(this ValkeyClient client, CancellationToken ct = default) =>
        Items(await client.ExecuteAsync(["CLUSTER", "SHARDS"], ct)).Select(ParseShard).ToArray();
    public static Task ClusterMeetAsync(this ValkeyClient client, string ip, int port, CancellationToken ct = default)
    {
        if (!IPAddress.TryParse(ip, out var address)) throw new ArgumentException("Numeric IP required", nameof(ip));
        if (port is < 1 or > 65535) throw new ArgumentOutOfRangeException(nameof(port));
        return Ok(client, ct, "CLUSTER", "MEET", address.ToString(), Number(port));
    }

    private static string[] Ranges(IEnumerable<SlotRange> slots)
    {
        var args = slots.Select(x => x.Checked()).SelectMany(x => new[] { Number(x.Start), Number(x.End) }).ToArray();
        return args.Length == 0 ? throw new ArgumentException("Missing slot ranges", nameof(slots)) : args;
    }

    public static Task ClusterAddSlotsRangeAsync(this ValkeyClient client, IEnumerable<SlotRange> slots, CancellationToken ct = default) =>
        Ok(client, ct, ["CLUSTER", "ADDSLOTSRANGE", .. Ranges(slots)]);
    public static Task ClusterReplicateAsync(this ValkeyClient client, string id, CancellationToken ct = default) =>
        Ok(client, ct, "CLUSTER", "REPLICATE", Required(id));
    public static Task ClusterFailoverAsync(this ValkeyClient client, CancellationToken ct = default) => Ok(client, ct, "CLUSTER", "FAILOVER");
    public static Task ClusterMigrateSlotsAsync(this ValkeyClient client, IEnumerable<SlotRange> slots, string id,
        ValkeyCredentials auth, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(auth);
        ArgumentException.ThrowIfNullOrWhiteSpace(id);
        return Ok(client, ct, ["CLUSTER", "MIGRATESLOTS", "SLOTSRANGE", .. Ranges(slots), "NODE", id, "AUTH", auth.Username, auth.Password]);
    }
    public static async Task<SlotMigration[]> ClusterGetSlotMigrationsAsync(this ValkeyClient client, CancellationToken ct = default) =>
        Items(await client.ExecuteAsync(["CLUSTER", "GETSLOTMIGRATIONS"], ct)).Select(ParseMigration).ToArray();
    public static Task ClusterCancelSlotMigrationsAsync(this ValkeyClient client, CancellationToken ct = default) =>
        Ok(client, ct, "CLUSTER", "CANCELSLOTMIGRATIONS");
    public static Task ClusterForgetAsync(this ValkeyClient client, string id, CancellationToken ct = default) =>
        Ok(client, ct, "CLUSTER", "FORGET", Required(id));

    public static async Task<string> SentinelMyIdAsync(this ValkeyClient client, CancellationToken ct = default)
    {
        string id = await Send(client, ct, "SENTINEL", "MYID");
        return id.Length == 40 && id.All(char.IsAsciiHexDigit) ? id : throw Invalid("Sentinel ID");
    }

    public static Task SentinelSetAsync(this ValkeyClient client, string primaryName, string option, string value,
        CancellationToken ct = default) => client.SentinelSetAsync(primaryName, [new(option, value)], ct);

    public static Task SentinelSetAsync(this ValkeyClient client, string primaryName,
        IEnumerable<KeyValuePair<string, string>> options, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(primaryName);
        ArgumentNullException.ThrowIfNull(options);
        List<string> command = ["SENTINEL", "SET", primaryName];
        foreach (var (option, value) in options)
        {
            ArgumentNullException.ThrowIfNull(value);
            command.Add(Required(option));
            command.Add(value);
        }
        if (command.Count == 3) throw new ArgumentException("Missing Sentinel options", nameof(options));
        return Ok(client, ct, command.ToArray());
    }

    public static Task SentinelFlushConfigAsync(this ValkeyClient client, CancellationToken ct = default) =>
        Ok(client, ct, "SENTINEL", "FLUSHCONFIG");

    public static async Task<long> SentinelResetAsync(this ValkeyClient client, string pattern, CancellationToken ct = default) =>
        ParseLong(await Send(client, ct, "SENTINEL", "RESET", Required(pattern)));

    public static async Task<SentinelInstance> SentinelMasterAsync(this ValkeyClient client, string name, CancellationToken ct = default) =>
        ParseSentinel(await client.ExecuteAsync(["SENTINEL", "MASTER", Required(name)], ct));
    public static async Task<SentinelInstance[]> SentinelReplicasAsync(this ValkeyClient client, string name, CancellationToken ct = default) =>
        Items(await client.ExecuteAsync(["SENTINEL", "REPLICAS", Required(name)], ct)).Select(ParseSentinel).ToArray();
    public static async Task<SentinelInstance[]> SentinelSentinelsAsync(this ValkeyClient client, string name, CancellationToken ct = default) =>
        Items(await client.ExecuteAsync(["SENTINEL", "SENTINELS", Required(name)], ct)).Select(ParseSentinel).ToArray();
    public static Task<string> SentinelCkQuorumAsync(this ValkeyClient client, string name, CancellationToken ct = default) =>
        Send(client, ct, "SENTINEL", "CKQUORUM", Required(name));
    public static async Task<ValkeyEndpoint?> SentinelGetMasterAddrByNameAsync(this ValkeyClient client, string name, CancellationToken ct = default) =>
        (await client.ExecuteAsync(["SENTINEL", "GET-MASTER-ADDR-BY-NAME", Required(name)], ct)).Unwrap() switch
        {
            Resp3Value.Null => null,
            Resp3Value.Array { Items: [var host, var port] } => Address(host, port),
            _ => throw Invalid("sentinel address")
        };
    public static Task SentinelFailoverCoordinatedAsync(this ValkeyClient client, string name, CancellationToken ct = default) =>
        Ok(client, ct, "SENTINEL", "FAILOVER", Required(name), "COORDINATED");
}
