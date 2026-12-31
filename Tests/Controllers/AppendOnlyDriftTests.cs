using ValkeyCube.Observation;
using ValkeyCube.Tests.Observation;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

[Collection("Topology status")]
public sealed class AppendOnlyDriftTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task DataPersistenceDriftIsReportedWithoutAnOnlineChange(bool cluster)
    {
        var f = new ObservationFixture(cluster);
        var address = ObservationFixture.Ip(0);
        var node = f.Nodes[address];
        f.Nodes[address] = node with { Persistence = new(false, false, false, false, "ok", "ok") };
        async Task<ObservedNodeRuntime> Observe() => (cluster
            ? (await f.ObserveCluster()).Shards[0].Members[0]
            : (await f.ObserveSentinel()).Core[0]).Live!;
        var runtime = await Observe();
        Assert.Equal(new ConfigDriftEntry("no", "yes"), runtime.AppendOnlyDrift);
        Assert.Empty(runtime.DynamicConfigDrift);
        f.Nodes[address] = node with { Config = new Dictionary<string, string>(node.Config) { ["appendonly"] = "no" } };
        Assert.Equal(runtime.AppendOnlyDrift, (await Observe()).AppendOnlyDrift);
        var missing = new Dictionary<string, string>(node.Config);
        missing.Remove("appendonly");
        f.Nodes[address] = node with { Config = missing };
        Assert.Equal(new ConfigDriftEntry(null, "yes"), (await Observe()).AppendOnlyDrift);
        f.Nodes[address] = node with { Config = missing, Persistence = new(false, true, false, false, "ok", "ok") };
        Assert.Null((await Observe()).AppendOnlyDrift);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task BypassedWebhookCannotLeaveReadyOrToggleAof(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        await f.Bootstrap();
        var sent = f.Wire.Sent.Count;
        if (cluster)
        {
            var root = await f.Cluster();
            root.Spec.Persistence.AppendOnly = false;
            await f.Client.UpdateAsync(root);
        }
        else
        {
            var root = await f.Sentinel();
            root.Spec.Persistence.AppendOnly = false;
            await f.Client.UpdateAsync(root);
        }
        await f.Turn(); // Refresh projected files.
        await f.Turn(); // Check steady state against the running nodes.
        Assert.Equal(sent, f.Wire.Sent.Count);
        var conditions = cluster ? (await f.Cluster()).Status!.Conditions! : (await f.Sentinel()).Status!.Conditions!;
        var ready = Assert.Single(conditions, c => c.Type == "Ready");
        Assert.Equal("False", ready.Status);
        Assert.Contains("appendonly is yes, expected no", ready.Message);
        if (cluster) Assert.Equal(0, (await f.Cluster()).Status!.ReadyShards);
        else
        {
            var status = (await f.Sentinel()).Status!;
            Assert.Equal(0, status.ReadyDataNodes);
            Assert.Equal(3, status.ReadySentinels);
        }
    }
}
