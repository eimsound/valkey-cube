using System.Buffers.Binary;
using System.Diagnostics;
using System.Security.Cryptography;
using Xunit;

namespace ValkeyCube.Protocol.Tests;

public sealed class DockerTests
{
    private sealed class DockerFactAttribute : FactAttribute
    {
        public DockerFactAttribute()
        {
            if (Environment.GetEnvironmentVariable("VALKEY_DOCKER_TEST") != "1")
                Skip = "Set VALKEY_DOCKER_TEST=1 to run against valkey/valkey:9";
        }
    }

    private static async Task<string> Docker(params string[] args)
    {
        var start = new ProcessStartInfo("docker") { RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (string arg in args) start.ArgumentList.Add(arg);
        using var process = Process.Start(start)!;
        var output = process.StandardOutput.ReadToEndAsync();
        var error = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(60));
        Assert.True(process.ExitCode == 0, await error);
        return (await output).Trim();
    }

    private static Task WaitReady(string id, int port, string password = "") =>
        Docker("exec", "-e", $"VALKEYCLI_AUTH={password}", id, "sh", "-c",
            $"for i in $(seq 1 100); do [ \"$(valkey-cli -p {port} ping)\" = PONG ] && exit 0; sleep 0.1; done; exit 1");

    [DockerFact]
    public async Task Valkey922CapturesExpiringHashAndPathHash()
    {
        string path = Path.GetFullPath($"capture-{Guid.NewGuid():N}.rdb");
        string id = await Docker("run", "-d", "--rm", "-p", "127.0.0.1::6379", "-p", "127.0.0.1::6380", "valkey/valkey:9",
            "valkey-server", "--save", "", "--repl-diskless-sync-delay", "0", "--requirepass", "test-only");
        try
        {
            string address = await Docker("port", id, "6379/tcp");
            await WaitReady(id, 6379, "test-only");
            var options = new ValkeyClientOptions(new("127.0.0.1", int.Parse(address.Split(':')[1])));
            var auth = new ValkeyCredentials("default", "test-only");
            using var client = await ValkeyClient.ConnectAsync(options);
            var hello = await client.Hello3Async(auth);
            Assert.Equal(new Version(9, 2, 2), hello.Version);
            Assert.Equal("PONG", await client.PingAsync());
            var info = await client.InfoAsync();
            Assert.Equal(hello.Version, info.Server.Version);
            Assert.Equal("master", info.Replication.Role);
            Assert.True(info.Memory.UsedMemory > 0);
            Assert.False(info.Persistence.Loading);
            Assert.Null(info.Memory.MaxMemory);
            Assert.Null(info.Replication.PrimaryEndpoint);
            Assert.Null((await client.InfoAsync("tls")).Tls);
            Assert.IsType<RoleInfo.Primary>(await client.RoleAsync());
            Assert.Contains("default", await client.AclUsersAsync());
            Assert.Equal(64, (await client.AclDigestAsync()).Length);
            Assert.Null(await client.AclGetUserAsync("observer"));
            await client.AclSetUserAsync("observer", ["on", ">secret", "+ping", "~items:*", "&alerts", "(+get ~extra)"]);
            var user = Assert.IsType<AclUserInfo>(await client.AclGetUserAsync("observer"));
            Assert.True(user.Enabled);
            Assert.Contains("on", user.Flags);
            Assert.Equal(Convert.ToHexStringLower(SHA256.HashData("secret"u8)), Assert.Single(user.PasswordHashes));
            Assert.Contains("+ping", user.Commands);
            Assert.Equal("~items:*", user.Keys);
            Assert.Equal("&alerts", user.Channels);
            Assert.Equal("~extra", Assert.Single(user.Selectors)["keys"]);
            using (var observer = await ValkeyClient.ConnectAsync(options))
            {
                await observer.Hello3Async(new("observer", "secret"));
                Assert.Equal(1, await client.ClientKillUserAsync("observer"));
                Assert.Equal(0, await client.ClientKillUserAsync("observer"));
            }
            Assert.Equal("no", (await client.ConfigGetAsync("appendonly"))["appendonly"]);
            await client.ExecuteAsync(["HSET", "hash-key", "field", "expiring"]);
            var expiry = Assert.IsType<Resp3Value.Array>(await client.ExecuteAsync(["HEXPIRE", "hash-key", "3600", "FIELDS", "1", "field"]));
            Assert.Equal(new Resp3Value.Integer(1), Assert.Single(expiry.Items));
            Assert.Equal(new Resp3Value.SimpleString("OK"), await client.ExecuteAsync(["PHSET", "path-key", "/x", "FIELDS", "1", "f", "data"]));

            var transfer = new ReplicationTransferClient(options, new(1024 * 1024, TimeSpan.FromSeconds(5),
                TimeSpan.FromSeconds(15))
            { Credentials = auth, ValkeyVersion = hello.Version.ToString() });
            var capture = await transfer.CaptureAsync(path);
            byte[] bytes = await File.ReadAllBytesAsync(path);
            Assert.True(bytes.AsSpan().StartsWith("VALKEY081"u8));
            Assert.True(bytes.AsSpan().IndexOf("hash-key"u8) > 0);
            Assert.True(bytes.AsSpan().IndexOf("path-key"u8) > 0);
            Assert.Equal(bytes.Length, capture.Digest.Length);
            Assert.Equal(Convert.ToHexStringLower(SHA256.HashData(bytes)), capture.Digest.Sha256);
            await Docker("cp", path, id + ":/data/capture.rdb");
            Assert.Contains("RDB looks OK", await Docker("exec", id, "valkey-check-rdb", "/data/capture.rdb"));

            // The independent verify step must catch invalid object types even with a valid CRC.
            bytes[9] = 0x7f;
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(^8), RdbCrc64.Compute(bytes.AsSpan(..^8)));
            await File.WriteAllBytesAsync(path, bytes);
            await Docker("cp", path, id + ":/data/invalid.rdb");
            await Docker("exec", id, "sh", "-c", "valkey-check-rdb /data/invalid.rdb; test $? -eq 1");

            await Docker("exec", id, "valkey-server", "--daemonize", "yes", "--port", "6380", "--save", "",
                "--replicaof", "127.0.0.1", "6379", "--masterauth", "test-only", "--requirepass", "test-only");
            await WaitReady(id, 6380, "test-only");
            string replicaAddress = await Docker("port", id, "6380/tcp");
            using var replica = await ValkeyClient.ConnectAsync(new(new("127.0.0.1", int.Parse(replicaAddress.Split(':')[1]))));
            await replica.Hello3Async(auth);
            var replication = (await replica.InfoAsync("replication")).Replication;
            for (int i = 0; i < 100 && replication.PrimaryLinkStatus != "up"; i++)
            {
                await Task.Delay(100);
                replication = (await replica.InfoAsync("replication")).Replication;
            }
            Assert.Equal("up", replication.PrimaryLinkStatus);
            Assert.Equal(new ValkeyEndpoint("127.0.0.1", 6379), replication.PrimaryEndpoint);
            Assert.True(replication.PrimaryLastIoSecondsAgo >= 0);
            Assert.Null(replication.PrimaryLinkDownSinceSeconds);
            var peer = Assert.Single((await client.InfoAsync("replication")).Replication.ConnectedReplicaPeers);
            Assert.Equal(new ValkeyEndpoint("127.0.0.1", 6380), peer.Endpoint);
            Assert.Equal("online", peer.State);
        }
        finally
        {
            File.Delete(path);
            await Docker("rm", "-f", id);
        }
    }

    [DockerFact]
    public async Task ClusterAndSentinelObservations()
    {
        string id = await Docker("run", "-d", "--rm", "-p", "127.0.0.1::6379", "-p", "127.0.0.1::26379",
            "valkey/valkey:9", "valkey-server", "--save", "", "--cluster-enabled", "yes");
        try
        {
            await Docker("exec", id, "sh", "-c",
                "printf 'port 26379\\nprotected-mode no\\nsentinel monitor primary 127.0.0.1 6379 1\\n' > /data/sentinel.conf && " +
                "valkey-server /data/sentinel.conf --sentinel --daemonize yes");
            async Task<ValkeyClient> Connect(int port)
            {
                string address = await Docker("port", id, $"{port}/tcp");
                await WaitReady(id, port);
                return await ValkeyClient.ConnectAsync(new(new("127.0.0.1", int.Parse(address.Split(':')[1]))));
            }

            using var cluster = await Connect(6379);
            Assert.Equal("cluster", (await cluster.Hello3Async()).Mode);
            await cluster.ClusterAddSlotsRangeAsync([new(0, 16383)]);
            Assert.Equal(16384, (await cluster.ClusterInfoAsync()).SlotsAssigned);
            var node = Assert.Single(await cluster.ClusterNodesAsync());
            Assert.Equal(await cluster.ClusterMyIdAsync(), node.Id);
            var shard = Assert.Single(await cluster.ClusterShardsAsync());
            var shardNode = Assert.Single(shard.Nodes);
            Assert.Equal(node.Id, shardNode.Id);
            Assert.Null(shardNode.Ip);
            Assert.Null(shardNode.Endpoint);
            await cluster.ConfigSetAsync("cluster-announce-hostname", "primary.test");
            await cluster.ConfigSetAsync("cluster-preferred-endpoint-type", "hostname");
            shardNode = Assert.Single(Assert.Single(await cluster.ClusterShardsAsync()).Nodes);
            Assert.Equal("primary.test", shardNode.Endpoint);
            Assert.Equal("primary.test", shardNode.Hostname);
            Assert.Equal(new SlotRange(0, 16383), Assert.Single(shard.Slots));
            Assert.Empty(await cluster.ClusterGetSlotMigrationsAsync());

            using var sentinel = await Connect(26379);
            Assert.Equal("sentinel", (await sentinel.Hello3Async()).Mode);
            Assert.Null((await sentinel.InfoAsync("tls")).Tls);
            Assert.Equal(new SentinelInfo(1, false, null, 0), (await sentinel.InfoAsync("sentinel")).Sentinel);
            Assert.Equal(40, (await sentinel.SentinelMyIdAsync()).Length);
            await sentinel.SentinelSetAsync("primary", "down-after-milliseconds", "35000");
            await sentinel.SentinelSetAsync("primary", [new("parallel-syncs", "2"), new("failover-timeout", "190000")]);
            await sentinel.SentinelFlushConfigAsync();
            Assert.Contains("primary", Assert.IsType<RoleInfo.Sentinel>(await sentinel.RoleAsync()).Monitored);
            var primary = await sentinel.SentinelMasterAsync("primary");
            Assert.Equal("35000", primary.Fields["down-after-milliseconds"]);
            Assert.Equal("2", primary.Fields["parallel-syncs"]);
            Assert.Equal("190000", primary.Fields["failover-timeout"]);
            Assert.Equal(primary.Endpoint, await sentinel.SentinelGetMasterAddrByNameAsync("primary"));
            Assert.Null(await sentinel.SentinelGetMasterAddrByNameAsync("nonexistent"));
            Assert.Empty(await sentinel.SentinelReplicasAsync("primary"));
            Assert.Empty(await sentinel.SentinelSentinelsAsync("primary"));
            Assert.StartsWith("OK", await sentinel.SentinelCkQuorumAsync("primary"));
            Assert.Equal(1, await sentinel.SentinelResetAsync("primary"));
            Assert.Equal(0, await sentinel.SentinelResetAsync("missing"));

            await Docker("exec", id, "valkey-server", "--daemonize", "yes", "--save", "", "--port", "6380",
                "--cluster-enabled", "yes", "--cluster-config-file", "nodes-6380.conf", "--requirepass", "test-only");
            await WaitReady(id, 6380, "test-only");
            await cluster.ClusterMeetAsync("127.0.0.1", 6380);
            string target = await Docker("exec", id, "valkey-cli", "-p", "6380", "-a", "test-only", "cluster", "myid");
            for (int i = 0; i < 100; i++)
            {
                if ((await cluster.ClusterInfoAsync()).State == "ok" &&
                    (await cluster.ClusterNodesAsync()).Any(n => n.Id == target && n.LinkState == "connected")) break;
                await Task.Delay(100);
            }
            await cluster.ClusterMigrateSlotsAsync([new(1, 5)], target, new("default", "test-only"));
            var migration = Assert.Single(await cluster.ClusterGetSlotMigrationsAsync());
            Assert.Equal(new SlotRange(1, 5), Assert.Single(migration.SlotRanges));
            Assert.Equal(target, migration.TargetNode);
            Assert.Null(migration.Message);
        }
        finally { await Docker("rm", "-f", id); }
    }
}
