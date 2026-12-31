using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Tests.Observation;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

[Collection("Topology status")]
public sealed class TlsReadinessTests
{
    private static async Task EnableTls(TopologyFixture f, bool mutual)
    {
        var tls = new ValkeyTlsSpec { SecretName = "custom-tls", RequireClientAuth = mutual };
        if (f.Target.Cluster != null)
        {
            var root = await f.Cluster();
            root.Spec!.Tls = tls;
            await f.Client.UpdateAsync(root);
        }
        else
        {
            var root = await f.Sentinel();
            root.Spec!.Tls = tls;
            await f.Client.UpdateAsync(root);
        }
    }

    private static async Task<List<V1Condition>> Conditions(TopologyFixture f) =>
        f.Target.Cluster != null ? (await f.Cluster()).Status!.Conditions! : (await f.Sentinel()).Status!.Conditions!;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CustomDomainCoversServiceSansPodProbesAndBackupCapture(bool cluster)
    {
        using var f = new PeripheralFixture(cluster: cluster, observationOptions: new() { ClusterDomain = "corp.local" });
        using var ca = new TlsSecretFixture();
        await EnableTls(f.F, true);
        var (secret, identity) = ca.Issue(cluster
            ? ["*.ns.svc.corp.local", "*.db-vkc-peers.ns.svc.corp.local"]
            : ["*.ns.svc.corp.local", "*.db-vks-peers.ns.svc.corp.local", "*.db-vks-sent-hl.ns.svc.corp.local"]);
        await f.Client.CreateAsync(secret);
        f.F.PeerIdentity = identity;
        await f.F.Bootstrap();
        var peers = cluster ? ".db-vkc-peers.ns.svc.corp.local" : ".db-vks-peers.ns.svc.corp.local";
        Assert.Contains(f.F.TlsHosts, host => host.EndsWith(peers, StringComparison.Ordinal));
        if (!cluster) Assert.Contains(f.F.TlsHosts, host => host.EndsWith(".db-vks-sent-hl.ns.svc.corp.local", StringComparison.Ordinal));
        Assert.All(f.F.TlsHosts, host => Assert.EndsWith(".svc.corp.local", host));

        f.F.TlsHosts.Clear();
        var backup = PeripheralFixture.NewBackup();
        backup.Spec!.TargetRef.Kind = f.F.Target.Names.Kind;
        await f.Client.CreateAsync(backup);
        await f.Run(f.Backup, "backup", 3);
        Assert.NotEmpty(f.F.TlsHosts);
        Assert.All(f.F.TlsHosts, host => Assert.EndsWith(".svc.corp.local", host));
        var job = Assert.Single(await f.Client.ListAsync<V1Job>());
        var captures = job.Spec.Template.Spec.InitContainers.Where(c => c.Args.Contains(ValkeyToolContract.TlsServerNameFlag)).ToArray();
        Assert.Equal(cluster ? 3 : 1, captures.Length);
        foreach (var capture in captures)
        {
            var host = capture.Args[capture.Args.IndexOf(ValkeyToolContract.TlsServerNameFlag) + 1];
            Assert.EndsWith(peers, host);
            Assert.Contains(host, f.F.TlsHosts);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task LoadedPodCertificateDoesNotProveServiceCoverage(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        using var ca = new TlsSecretFixture();
        await EnableTls(f, true);
        string[] pods = cluster ? ["*.db-vkc-peers.ns.svc.cluster.local"]
            : ["*.db-vks-peers.ns.svc.cluster.local", "*.db-vks-sent-hl.ns.svc.cluster.local"];
        var (valid, first) = ca.Issue([.. pods, "*.ns.svc.cluster.local"]);
        await f.Client.CreateAsync(valid);
        f.PeerIdentity = first;
        await f.Bootstrap();
        var sent = f.Wire.Sent.Count;
        var (bad, loaded) = ca.Issue(pods);
        var secret = await f.Client.GetAsync<V1Secret>(new("ns", "custom-tls"));
        secret.Data = bad.Data;
        await f.Client.UpdateAsync(secret);
        await f.Turn();
        f.Clock.Advance(90);
        f.PeerIdentity = loaded;
        var observed = cluster
            ? (await new ClusterObserver(f.Client, f).ObserveAsync(await f.Cluster())).Shards[0].Members
            : (await new SentinelObserver(f.Client, f).ObserveAsync(await f.Sentinel())).Voters;
        Assert.All(observed, m => Assert.Equal(TlsRotationStatus.Converged, m.Live!.TlsRotationStatus));
        await f.Turn();
        await f.Turn();
        var conditions = await Conditions(f);
        Assert.Contains(conditions, c => c.Type == "Ready" && c.Status == "False");
        var degraded = Assert.Single(conditions, c => c.Type == "Degraded" && c.Status == "True");
        Assert.Equal("TlsServiceSanMismatch", degraded.Reason);
        Assert.Contains(f.Target.Names.Client, degraded.Message);
        Assert.Contains("6 of 6 members", degraded.Message);
        var warning = Assert.Single(f.Events.Events, e => e.Reason == degraded.Reason && e.Message.Contains("6 of 6 members"));
        Assert.Equal(degraded.Message, warning.Message);
        Assert.Equal(sent, f.Wire.Sent.Count);

        secret = await f.Client.GetAsync<V1Secret>(new("ns", "custom-tls"));
        secret.Data = valid.Data;
        await f.Client.UpdateAsync(secret);
        await f.Turn();
        Assert.Contains(await Conditions(f), c => c.Type == "Ready" && c.Status == "False");
        f.PeerIdentity = first;
        await f.Turn();
        Assert.Contains(await Conditions(f), c => c.Type == "Ready" && c.Status == "True");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ServerOnlyBootstrapWaitsForSuppliedSecretAndMatchingKey(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        using var ca = new TlsSecretFixture();
        await EnableTls(f, false);
        await f.Start();
        Assert.Contains(await Conditions(f), c => c.Type == "Degraded" && c.Reason == "TlsSecretUnavailable");
        var (secret, identity) = ca.Issue(cluster
            ? ["*.ns.svc.cluster.local", "*.db-vkc-peers.ns.svc.cluster.local"]
            : ["*.ns.svc.cluster.local", "*.db-vks-peers.ns.svc.cluster.local", "*.db-vks-sent-hl.ns.svc.cluster.local"]);
        var key = secret.Data["tls.key"];
        secret.Data.Remove("tls.key");
        await f.Client.CreateAsync(secret);
        f.PeerIdentity = identity;
        await f.Turn();
        Assert.Contains(await Conditions(f), c => c.Type == "Degraded" && c.Reason == "InvalidTlsKey");
        Assert.Contains(f.Events.Events, e => e.Reason == "InvalidTlsKey" && e.Message.Contains("tls.key"));
        Assert.Empty(f.Wire.Sent);
        secret = await f.Client.GetAsync<V1Secret>(new("ns", "custom-tls"));
        secret.Data["tls.key"] = key;
        await f.Client.UpdateAsync(secret);
        await f.Turn();
        await f.ReadyPods();
        await f.Turn();
        if (!cluster) await f.ReadyPods();
        await f.Turn();
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Client);
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Read);
        await f.Turn();
        Assert.Contains(await Conditions(f), c => c.Type == "Ready" && c.Status == "True");
    }
}
