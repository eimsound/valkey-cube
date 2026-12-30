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

    [DockerFact]
    public async Task Valkey922CapturesExpiringHashAndPathHash()
    {
        string path = Path.GetFullPath($"capture-{Guid.NewGuid():N}.rdb");
        string id = await Docker("run", "-d", "--rm", "-p", "127.0.0.1::6379", "valkey/valkey:9",
            "valkey-server", "--save", "", "--repl-diskless-sync-delay", "0", "--requirepass", "test-only");
        try
        {
            string address = await Docker("port", id, "6379/tcp");
            for (int i = 0; i < 50; i++)
            {
                if (await Docker("exec", id, "valkey-cli", "-a", "test-only", "ping") == "PONG") break;
                await Task.Delay(100);
            }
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
            Assert.NotNull((await client.InfoAsync("tls")).Tls);
            Assert.IsType<RoleInfo.Primary>(await client.RoleAsync());
            Assert.Contains("default", await client.AclUsersAsync());
            Assert.Equal(64, (await client.AclDigestAsync()).Length);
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
                for (int i = 0; i < 50; i++)
                {
                    if (await Docker("exec", id, "valkey-cli", "-p", port.ToString(), "ping") == "PONG") break;
                    await Task.Delay(100);
                }
                return await ValkeyClient.ConnectAsync(new(new("127.0.0.1", int.Parse(address.Split(':')[1]))));
            }

            using var cluster = await Connect(6379);
            Assert.Equal("cluster", (await cluster.Hello3Async()).Mode);
            await cluster.ClusterAddSlotsRangeAsync([new(0, 16383)]);
            Assert.Equal(16384, (await cluster.ClusterInfoAsync()).SlotsAssigned);
            var node = Assert.Single(await cluster.ClusterNodesAsync());
            Assert.Equal(await cluster.ClusterMyIdAsync(), node.Id);
            var shard = Assert.Single(await cluster.ClusterShardsAsync());
            Assert.Equal(node.Id, Assert.Single(shard.Nodes).Id);
            Assert.Equal(new SlotRange(0, 16383), Assert.Single(shard.Slots));
            Assert.Empty(await cluster.ClusterGetSlotMigrationsAsync());

            using var sentinel = await Connect(26379);
            Assert.Equal("sentinel", (await sentinel.Hello3Async()).Mode);
            Assert.Null((await sentinel.InfoAsync("tls")).Tls);
            Assert.Contains("primary", Assert.IsType<RoleInfo.Sentinel>(await sentinel.RoleAsync()).Monitored);
            var primary = await sentinel.SentinelMasterAsync("primary");
            Assert.Equal(primary.Endpoint, await sentinel.SentinelGetMasterAddrByNameAsync("primary"));
            Assert.Null(await sentinel.SentinelGetMasterAddrByNameAsync("nonexistent"));
            Assert.Empty(await sentinel.SentinelReplicasAsync("primary"));
            Assert.Empty(await sentinel.SentinelSentinelsAsync("primary"));
            Assert.StartsWith("OK", await sentinel.SentinelCkQuorumAsync("primary"));
        }
        finally { await Docker("rm", "-f", id); }
    }
}
