using System.Diagnostics;
using System.Text;
using ValkeyCube.Protocol;
using ValkeyCube.Observation;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Observation;

public sealed class DockerObservationTests
{
    private sealed class DockerFactAttribute : FactAttribute
    {
        public DockerFactAttribute()
        {
            if (Environment.GetEnvironmentVariable("VALKEY_DOCKER_TEST") != "1")
                Skip = "Set VALKEY_DOCKER_TEST=1 to run TLS observation against Valkey 9.2.2";
        }
    }

    private static async Task<string> Docker(string? input, params string[] args)
    {
        var start = new ProcessStartInfo("docker")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            RedirectStandardInput = true
        };
        foreach (var arg in args) start.ArgumentList.Add(arg);
        using var process = Process.Start(start)!;
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        if (input != null) await process.StandardInput.WriteAsync(input);
        process.StandardInput.Close();
        await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(30));
        Assert.True(process.ExitCode == 0, await stderr + await stdout);
        return (await stdout).Trim();
    }

    [DockerFact]
    public async Task AuthenticatedTlsClusterDataAndSentinelUseFullHandshakeAndFreshCredentialFallback()
    {
        var ids = new List<string>();
        async Task<string> Start(ObservationFixture f, WorkloadMember member, string? primary = null)
        {
            var id = await Docker(null, "run", "-d", "valkey/valkey:9", "sleep", "150");
            ids.Add(id);
            var address = await Docker(null, "inspect", "-f", "{{.NetworkSettings.Networks.bridge.IPAddress}}", id);
            var voter = member.Tier == MemberTier.Sentinel;
            var port = voter ? 26379 : 6379;
            var mode = voter ? "--sentinel" : "";
            var acl = Encoding.UTF8.GetString(f.Acl.Data[voter ? "sentinel-users.acl" : "users.acl"]);
            var config = $"""
                port 0
                tls-port {port}
                tls-cert-file /data/tls.crt
                tls-key-file /data/tls.key
                tls-ca-cert-file /data/ca.crt
                tls-auth-clients yes
                tls-replication yes
                aclfile /data/users.acl
                dir /data
                daemonize yes
                logfile /data/log
                """;
            if (f.Target.Names.IsCluster) config += "\ncluster-enabled yes\ntls-cluster yes";
            if (voter) config += "\n" + ValkeyConfigRenderer.RenderSentinelBootstrap(f.Sentinel.Spec!,
                System.Net.IPAddress.Parse(primary!), f.Credentials);
            var script = new StringBuilder("set -eu\numask 077\ncd /data\n");
            void File(string name, string content) => script.Append($"cat > {name} <<'END'\n{content}\nEND\n");
            foreach (var (name, bytes) in f.Tls.Data) File(name, Encoding.ASCII.GetString(bytes));
            File("users.acl", acl);
            File("server.conf", config);
            script.Append($"""
                valkey-server /data/server.conf {mode}
                for i in $(seq 1 60); do
                  if VALKEYCLI_AUTH=test-only valkey-cli --user {InternalUsers.Operator} --tls --cert tls.crt --key tls.key --cacert ca.crt -p {port} ping 2>/dev/null | grep -q PONG; then exit 0; fi
                  sleep 0.1
                done
                cat log
                exit 1
                """);
            await Docker(script.ToString(), "exec", "-i", id, "sh");
            f.Add(member, address);
            return address;
        }

        static ObservedNodeRuntime Check(ObservedMember member, ObservationFixture f)
        {
            Assert.True(member.Runtime is Observation<ObservedNodeRuntime>.Known, member.Runtime.ToString());
            var node = ((Observation<ObservedNodeRuntime>.Known)member.Runtime).Value;
            Assert.Equal(new Version(9, 2, 2), node.Version);
            Assert.Equal(f.Identity.Sha256Fingerprint, node.RemoteCertificate?.Sha256Fingerprint);
            Assert.Equal(f.Identity.SerialNumber, node.RemoteCertificate?.SerialNumber);
            Assert.Equal(TlsRotationStatus.Converged, node.TlsRotationStatus);
            return node;
        }

        try
        {
            var cluster = new ObservationFixture(populate: false);
            await Start(cluster, new(MemberRole.Primary, 0, 1, 0));
            cluster.Acl.Data[InternalUsers.Operator] = "new-password"u8.ToArray();
            cluster.Acl.Data[InternalUsers.Operator + "-secondary"] = "test-only"u8.ToArray();
            var live = new LiveValkeyNodeProbe();
            var observed = await new ClusterObserver(cluster.Reader(), live).ObserveAsync(cluster.Cluster);
            var data = Check(Assert.Single(observed.Shards[0].Members), cluster);
            Assert.Equal(OperatorCredentialUsed.Secondary, data.OperatorCredentialUsed);
            Assert.NotNull(data.Tls?.ServerSerial);
            Assert.NotNull(data.NativeId);
            Assert.Equal(new SlotRange(0, 16383), Assert.Single(observed.UnassignedSlotRanges));

            var sentinel = new ObservationFixture(false, populate: false);
            var primary = await Start(sentinel, new(MemberRole.Primary, 0, 1));
            await Start(sentinel, new(MemberRole.Sentinel, 1, 1), primary);
            var topology = await new SentinelObserver(sentinel.Reader(), live).ObserveAsync(sentinel.Sentinel);
            var master = Check(Assert.Single(topology.Core), sentinel);
            Assert.Equal(OperatorCredentialUsed.Primary, master.OperatorCredentialUsed);
            Assert.False(master.AclDrifted);
            // The 9.2.2 image enables lazy eviction by default. DP4 compares against the API reset value.
            Assert.Equal(new ConfigDriftEntry("yes", "no"), master.DynamicConfigDrift["lazyfree-lazy-eviction"]);
            Assert.DoesNotContain("repl-backlog-size", master.DynamicConfigDrift.Keys);
            var voter = Check(Assert.Single(topology.Voters), sentinel);
            Assert.Equal(ObservedNodeRole.Sentinel, voter.Role);
            Assert.Equal(primary, voter.Vote?.ReportedAddress?.Host);
            Assert.False(voter.AclDrifted);
            Assert.Empty(voter.DynamicConfigDrift);
            Assert.Null(voter.Tls);
            Assert.Contains("*.cache-vks-sent-hl.ns.svc.cluster.local", voter.RemoteCertificate!.DnsNames);
        }
        finally
        {
            if (ids.Count > 0) await Docker(null, ["rm", "-fv", .. ids]);
        }
    }
}
