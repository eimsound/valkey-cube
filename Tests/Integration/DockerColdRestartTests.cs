using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;
using Xunit.Abstractions;

namespace ValkeyCube.Tests.Integration;

[Collection("Integration")]
public sealed class DockerColdRestartTests(ITestOutputHelper output)
{
    private readonly InternalCredentialBundle credentials = InternalCredentialBundle.Generate();
    private readonly List<string> containers = [], networks = [], volumes = [];

    private static Task<string> Docker(params string[] args) => DockerRuntime.Run("docker", args);

    private async Task<ClusterNodeAddress[]> Start()
    {
        // Keep both internal bridges allocated so even rapid address reuse is impossible.
        var network = "cold-" + Guid.NewGuid().ToString("N");
        await Docker("network", "create", "--internal", network);
        networks.Add(network);
        List<ClusterNodeAddress> addresses = [];
        foreach (var volume in volumes)
        {
            var id = await Docker("run", "-d", "--network", network, "-v", volume + ":/data",
                "valkey/valkey:9", "valkey-server", "--cluster-enabled", "yes", "--cluster-allow-replica-migration", "no",
                "--appendonly", "yes", "--appendfsync", "always", "--save", "", "--repl-diskless-sync-delay", "0",
                "--requirepass", credentials.ReplicationPassword, "--masterauth", credentials.ReplicationPassword,
                "--user", InternalUsers.Operator, "on", ">" + credentials.OperatorPrimaryPassword, "~*", "&*", "+@all");
            containers.Add(id);
            var ip = await Docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", id);
            addresses.Add(new(IPAddress.Parse(ip), 6379, 16379));
        }
        foreach (var address in addresses)
        {
            using var ready = await Until(async () =>
            {
                try { return await Connect(address); }
                catch (SocketException) { return null; }
            }, () => $"Startup at {address}");
        }
        return addresses.ToArray();
    }

    private async Task<ValkeyClient> Connect(ClusterNodeAddress address)
    {
        var client = await ValkeyClient.ConnectAsync(new(address.Endpoint));
        try
        {
            var hello = await client.Hello3Async(new(InternalUsers.Operator, credentials.OperatorPrimaryPassword));
            Assert.Equal(new Version(9, 2, 2), hello.Version);
            return client;
        }
        catch { client.Dispose(); throw; }
    }

    private static async Task<T> Until<T>(Func<Task<T?>> read, Func<string> reason) where T : class
    {
        var timer = Stopwatch.StartNew();
        while (timer.Elapsed < TimeSpan.FromSeconds(60))
        {
            if (await read() is { } result) return result;
            await Task.Delay(150);
        }
        throw new TimeoutException(reason());
    }

    private async Task<ColdRestartMember[]> Bootstrap(ClusterNodeAddress[] addresses)
    {
        var ids = await Task.WhenAll(addresses.Select(async address =>
        {
            using var client = await Connect(address);
            return await client.ClusterMyIdAsync();
        }));
        using var seed = await Connect(addresses[0]);
        foreach (var address in addresses.Skip(1))
            await seed.ClusterMeetAsync(address.Endpoint.Host, address.Port);

        for (int i = 0; i < addresses.Length; i++)
        {
            using var client = await Connect(addresses[i]);
            await Until(async () =>
            {
                var nodes = await client.ClusterNodesAsync();
                return ids.ToHashSet().SetEquals(nodes.Where(n => n.LinkState == "connected").Select(n => n.Id)) ? nodes : null;
            }, () => "Initial membership");
            if (i < 3) await client.ClusterAddSlotsRangeAsync([new(16384 * i / 3, 16384 * (i + 1) / 3 - 1)]);
            else await client.ClusterReplicateAsync(ids[i - 3]);
        }
        return ids.Select((id, i) => new ColdRestartMember($"pod-{i}", id, i < 3 ? null : ids[i - 3])).ToArray();
    }

    // Hash tags route to slots 3124, 7189 and 11382 respectively.
    private static readonly string[] Tags = ["{app:s2}", "{app:s3}", "{app:s0}"];

    private static async Task<Dictionary<string, byte[]>> Data(ValkeyClient client, string tag, bool write)
    {
        string[][] commands =
        [
            ["SET", tag + ":string", "value-" + tag],
            ["HSET", tag + ":hash", "field", "value"],
            ["RPUSH", tag + ":list", "one", "two"],
            ["SADD", tag + ":set", "one", "two"],
            ["ZADD", tag + ":zset", "1.25", "one", "-2", "two"],
            ["XADD", tag + ":stream", "1-0", "field", "value"],
            ["PHSET", tag + ":path", "/branch", "FIELDS", "1", "field", "value"],
            ["SETBIT", tag + ":bitmap", "128", "1"],
            ["PFADD", tag + ":hll", "one", "two"],
            ["GEOADD", tag + ":geo", "13.4", "52.5", "Berlin"]
        ];
        Dictionary<string, byte[]> values = [];
        foreach (var command in commands)
        {
            if (write) await client.ExecuteAsync(command);
            var value = Assert.IsType<Resp3Value.BulkString>(await client.ExecuteAsync(["DUMP", command[1]]));
            values.Add(command[1], value.Payload.ToArray());
        }
        return values;
    }

    [DockerFact]
    public async Task SixOriginalVolumesReuniteAfterEveryIpChanges()
    {
        using var probe = new LiveValkeyNodeProbe();
        try
        {
            for (int i = 0; i < 6; i++) volumes.Add(await Docker("volume", "create"));
            var before = await Start();
            var members = await Bootstrap(before);
            List<Dictionary<string, byte[]>> data = [];
            for (int i = 0; i < 3; i++)
            {
                using var client = await Connect(before[i]);
                await Until(async () =>
                {
                    var info = await client.ClusterInfoAsync();
                    return info.State == "ok" && info.SlotsOk == 16384 ? info : null;
                }, () => "Initial slots");
                data.Add(await Data(client, Tags[i], true));
            }

            string? reason = null;
            async Task<ColdRestartPod[]?> Observe(ClusterNodeAddress[] addresses)
            {
                var readings = await Task.WhenAll(addresses.Select(a => probe.ProbeAsync(
                    new(a.Endpoint, ProbeKind.ClusterData, credentials, null, null))));
                List<ColdRestartPod> pods = [];
                for (int i = 0; i < addresses.Length; i++)
                {
                    if (readings[i] is not Observation<NodeReadings>.Known k)
                    {
                        reason = $"{members[i].Pod}: {readings[i]}";
                        return null; // Retry the entire pass. Never mix old and new evidence.
                    }
                    pods.Add(new(members[i].Pod, addresses[i], k.Value));
                }
                return pods.ToArray();
            }

            var baseline = await Until(async () =>
            {
                if (await Observe(before) is not { } pods) return null;
                var result = ColdRestartEvidence.Capture(members, pods);
                if (result is Observation<ColdRestartBaseline>.Known k) return k.Value;
                reason = result.ToString();
                return null;
            }, () => $"Baseline: {reason}");

            await Docker(["stop", .. containers]);
            await Docker(["rm", .. containers]);
            containers.Clear();
            var after = await Start();
            Assert.Empty(before.Intersect(after));

            Task<ColdRestartEvidence> Verify(Func<ColdRestartEvidence, bool> ready) => Until(async () =>
            {
                if (await Observe(after) is not { } pods) return null;
                var result = ColdRestartEvidence.Verify(baseline, pods);
                if (result is Observation<ColdRestartEvidence>.Known k)
                {
                    if (ready(k.Value)) return k.Value;
                    reason = k.Value.PendingReason;
                }
                else reason = result.ToString();
                return null;
            }, () => $"Reunion: {reason}");

            var evidence = await Verify(_ => true);
            Assert.False(evidence.Converged);
            // Check each loaded volume before a replica can resynchronize from its primary.
            for (int i = 0; i < after.Length; i++)
            {
                using var client = await Connect(after[i]);
                Assert.Equal(new Resp3Value.Integer(data[i % 3].Count), await client.ExecuteAsync(["DBSIZE"]));
            }
            HashSet<ColdRestartNode> targets = [];
            while (evidence.NextMeet is { } pair)
            {
                Assert.True(targets.Add(pair.Target));
                Assert.Null(pair.Source.Member.PrimaryId);
                Assert.False(evidence.Confirms(pair));
                output.WriteLine($"{pair.Source.Member.Pod} MEET {pair.Target.Member.Pod} {pair.Target.Address.Endpoint}");
                using var client = await Connect(pair.Source.Address);
                await client.ClusterMeetAsync(pair.Target.Address.Endpoint.Host, pair.Target.Address.Port);
                evidence = await Verify(e => e.Confirms(pair));
            }
            Assert.InRange(targets.Count, 5, 6);
            await Verify(e => e.Converged);
            for (int i = 0; i < after.Length; i++)
            {
                using var client = await Connect(after[i]);
                if (i >= 3) await client.ExecuteAsync(["READONLY"]);
                var actual = await Data(client, Tags[i % 3], false);
                foreach (var (key, value) in data[i % 3]) Assert.Equal(value, actual[key]);
            }
        }
        finally
        {
            if (containers.Count > 0) await Docker(["rm", "-f", .. containers]);
            if (volumes.Count > 0) await Docker(["volume", "rm", .. volumes]);
            if (networks.Count > 0) await Docker(["network", "rm", .. networks]);
        }
    }
}
