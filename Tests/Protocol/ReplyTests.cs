using Xunit;
using static ValkeyCube.Protocol.Tests.Loopback;

namespace ValkeyCube.Protocol.Tests;

public sealed class ReplyTests
{
    [Theory]
    [InlineData("10.0.0.1:6379@16379", "10.0.0.1")]
    [InlineData("2001:db8::1:6379@16379,host", "2001:db8::1")]
    [InlineData("cache:6379@16379", null)]
    [InlineData("10.0.0.1:6379", null)]
    [InlineData("10.0.0.1:6379@65536", null)]
    [InlineData("10.0.0.1:0@16379", null)]
    public void ClusterAddressRetainsBothPortsAndRequiresNumericIp(string address, string? ip)
    {
        var node = ValkeyReplies.ParseNode($"id {address} master - 0 0 1 connected");
        Assert.Equal(address, node.Address);
        Assert.Equal(ip == null ? null : new ClusterNodeAddress(System.Net.IPAddress.Parse(ip), 6379, 16379),
            node.NumericAddress);
    }

    [Fact]
    public async Task FailoverPreservesBothShardMastersAndOnlyThePromotedNodesSlotClaim()
    {
        const string old = "3ae8425c771727621a950845970925da770aa56e";
        const string promoted = "9f01e18fe7219b1131f98412d14dc879cf4cdc60";
        static string Master(string id, string ip, string health) =>
            $"%7\r\n+id\r\n+{id}\r\n+tls-port\r\n:6379\r\n+ip\r\n+{ip}\r\n+endpoint\r\n+{ip}\r\n" +
            $"+role\r\n+master\r\n+replication-offset\r\n:58181\r\n+health\r\n+{health}\r\n";
        using var server = new Loopback();
        var peer = server.Respond(async stream =>
        {
            await Expect(stream, "CLUSTER", "NODES");
            var lines = $"{promoted} 10.85.3.51:6379@16379 myself,master - 0 0 6 connected 0-5461\n" +
                $"{old} 10.85.0.165:6379@16379 master,fail - 1798706379955 1798706377000 1 connected\n";
            await Send(stream, $"${lines.Length}\r\n{lines}\r\n");
            await Expect(stream, "CLUSTER", "SHARDS");
            await Send(stream, "*1\r\n%3\r\n+slots\r\n*2\r\n:0\r\n:5461\r\n+nodes\r\n*2\r\n" +
                Master(old, "10.85.0.165", "fail") + Master(promoted, "10.85.3.51", "online") +
                "+id\r\n+d413b63b6d514b8b9e2ff134ed21d3bf9370176e\r\n");
        });
        using var client = await ValkeyClient.ConnectAsync(server.Options);
        var nodes = await client.ClusterNodesAsync();
        var shard = Assert.Single(await client.ClusterShardsAsync());
        Assert.Equal([new SlotRange(0, 5461)], shard.Slots);
        Assert.Equal([(old, "master", "fail"), (promoted, "master", "online")],
            shard.Nodes.Select(n => (n.Id, n.Role, n.Health)));
        Assert.Equal(shard.Slots, nodes.Single(n => n.Id == promoted).Slots);
        var failed = nodes.Single(n => n.Id == old);
        Assert.Contains("fail", failed.Flags);
        Assert.Empty(failed.Slots);
        await peer;
    }

    [Fact]
    public void TlsSerialPresenceControlsExpiryAndSection()
    {
        Assert.Null(ValkeyInfo.Parse("# TLS\ntls_server_cert_serial:NoNe\ntls_client_cert_serial:\n").Tls);
        Assert.Equal(new TlsInfo(null, null, null, "AB"), ValkeyInfo.Parse(
            "# TLS\ntls_ca_cert_serial:AB\ntls_server_cert_expires_in_seconds:0").Tls);
        Assert.Equal(new TlsInfo("FF", 0, null, null), ValkeyInfo.Parse(
            "# TLS\ntls_server_cert_serial:FF\ntls_server_cert_expires_in_seconds:0\ntls_client_cert_serial:none").Tls);
    }

    [Fact]
    public void ReplicationDistinguishesMissingValuesFromZero()
    {
        var info = ValkeyInfo.Parse("""
            # Replication
            role:slave
            master_host:host
            master_port:6380
            master_replid:id
            master_repl_offset:123
            slave_repl_offset:-1
            master_last_io_seconds_ago:-1
            master_link_down_since_seconds:-1
            connected_slaves:2
            slave0:ip=::1,port=6379,state=online,offset=0,lag=0,type=replica
            slave1:ip=10.1.2.3,port=6380,state=wait_bgsave,offset=-1,lag=-2
            # Memory
            used_memory:5
            used_memory_rss:6
            maxmemory:100
            """);
        Assert.Equal(100, info.Memory.MaxMemory);
        Assert.Null(info.Sentinel);
        var replica = info.Replication;
        Assert.Null(replica.ReplicaOffset);
        Assert.Null(replica.PrimaryLastIoSecondsAgo);
        Assert.Null(replica.PrimaryLinkDownSinceSeconds);
        Assert.Equal(new ValkeyEndpoint("host", 6380), replica.PrimaryEndpoint);
        Assert.Equal([new ReplicationPeerStatus(new("::1", 6379), "online", 0, 0),
            new ReplicationPeerStatus(new("10.1.2.3", 6380), "wait_bgsave", null, null)], replica.ConnectedReplicaPeers);
    }

    [Theory]
    [InlineData(0, 10, null)]
    [InlineData(1, -1, null)]
    [InlineData(1, 0, 0L)]
    public void SentinelTilt(int tilt, int seconds, long? expected)
    {
        var info = ValkeyInfo.Parse($"# Sentinel\nsentinel_masters:2\nsentinel_tilt:{tilt}\n" +
            $"sentinel_tilt_since_seconds:{seconds}\nsentinel_running_scripts:1");
        Assert.Equal(new SentinelInfo(2, tilt == 1, expected, 1), info.Sentinel);
    }

    [Fact]
    public async Task ReplicaImportCanOmitBothNodeIdentities()
    {
        using var server = new Loopback();
        var peer = server.Respond(async stream =>
        {
            await Expect(stream, "CLUSTER", "GETSLOTMIGRATIONS");
            await Send(stream, "*1\r\n%5\r\n+name\r\n+m\r\n+operation\r\n+IMPORT\r\n+slot_ranges\r\n+4096-4096\r\n" +
                "+state\r\n+success\r\n+message\r\n+\r\n");
        });
        using var client = await ValkeyClient.ConnectAsync(server.Options);
        var migration = Assert.Single(await client.ClusterGetSlotMigrationsAsync());
        Assert.Null(migration.SourceNode);
        Assert.Null(migration.TargetNode);
        Assert.Equal("success", migration.State);
        Assert.Equal(new SlotRange(4096, 4096), Assert.Single(migration.SlotRanges));
        await peer;
    }

    [Theory]
    [InlineData("IMPORT", "source_node", "target_node")]
    [InlineData("IMPORT", "target_node", "source_node")]
    [InlineData("EXPORT", null, "source_node")]
    public async Task MigrationRejectsMissingNodeIdentities(string operation, string? present, string missing)
    {
        using var server = new Loopback();
        var peer = server.Respond(async stream =>
        {
            await Expect(stream, "CLUSTER", "GETSLOTMIGRATIONS");
            var node = present == null ? "" : $"+{present}\r\n+a\r\n";
            await Send(stream, $"*1\r\n%{(present == null ? 5 : 6)}\r\n+name\r\n+m\r\n+operation\r\n+{operation}\r\n" +
                $"+slot_ranges\r\n+4096-4096\r\n{node}+state\r\n+success\r\n+message\r\n+\r\n");
        });
        using var client = await ValkeyClient.ConnectAsync(server.Options);
        var error = await Assert.ThrowsAsync<Resp3ProtocolException>(() => client.ClusterGetSlotMigrationsAsync());
        Assert.Contains(missing, error.Message);
        await peer;
    }

    [Fact]
    public async Task OptionalShardAddressesAndMigrationRanges()
    {
        using var server = new Loopback();
        var peer = server.Respond(async stream =>
        {
            await Expect(stream, "CLUSTER", "SHARDS");
            await Send(stream, "*1\r\n%3\r\n+id\r\n+s\r\n+slots\r\n*0\r\n+nodes\r\n*1\r\n%7\r\n" +
                "+id\r\n+n\r\n+role\r\n+master\r\n+health\r\n+online\r\n+replication-offset\r\n:0\r\n" +
                "+ip\r\n_\r\n+endpoint\r\n_\r\n+hostname\r\n$0\r\n\r\n");
            foreach (string ranges in new[] { "0 2-3, 5,6-8", "", "1-16384" })
            {
                await Expect(stream, "CLUSTER", "GETSLOTMIGRATIONS");
                await Send(stream, $"*1\r\n%7\r\n+name\r\n+m\r\n+operation\r\n+import\r\n+slot_ranges\r\n+{ranges}\r\n" +
                    "+source_node\r\n+a\r\n+target_node\r\n+b\r\n+state\r\n+running\r\n+message\r\n+\r\n");
            }
        });
        using var client = await ValkeyClient.ConnectAsync(server.Options);
        var node = Assert.Single(Assert.Single(await client.ClusterShardsAsync()).Nodes);
        Assert.Null(node.Ip);
        Assert.Null(node.Endpoint);
        Assert.Null(node.Hostname);
        var migration = Assert.Single(await client.ClusterGetSlotMigrationsAsync());
        Assert.Null(migration.Message);
        Assert.Equal("0 2-3, 5,6-8", migration.Fields["slot_ranges"]);
        Assert.Equal([new(0, 0), new(2, 3), new(5, 5), new(6, 8)], migration.SlotRanges);
        Assert.Empty(Assert.Single(await client.ClusterGetSlotMigrationsAsync()).SlotRanges);
        await Assert.ThrowsAsync<Resp3ProtocolException>(() => client.ClusterGetSlotMigrationsAsync());
        await peer;
    }

    [Fact]
    public async Task AclArrayFlagsAndInvalidSentinelIds()
    {
        using var server = new Loopback();
        var peer = server.Respond(async stream =>
        {
            await Expect(stream, "ACL", "GETUSER", "user");
            await Send(stream, "%6\r\n+flags\r\n*1\r\n+off\r\n+passwords\r\n*0\r\n+commands\r\n+-@all\r\n" +
                "+keys\r\n+\r\n+channels\r\n+\r\n+selectors\r\n*0\r\n");
            foreach (string id in new[] { "abc", new string('g', 40) })
            {
                await Expect(stream, "SENTINEL", "MYID");
                await Send(stream, $"+{id}\r\n");
            }
        });
        using var client = await ValkeyClient.ConnectAsync(server.Options);
        Assert.False((await client.AclGetUserAsync("user"))!.Enabled);
        await Assert.ThrowsAsync<Resp3ProtocolException>(() => client.SentinelMyIdAsync());
        await Assert.ThrowsAsync<Resp3ProtocolException>(() => client.SentinelMyIdAsync());
        await peer;
    }
}
