using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Controllers;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

[Collection("Topology status")]
public sealed class ReaderDrainTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PartialReductionWaitsForAllSlicesAndRestartsWindowOnEvidenceLoss(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        await f.Bootstrap();
        var names = f.Target.Names;
        async Task Sync()
        {
            await ReadEndpointSlices.Sync(f.Client, names.Client);
            await ReadEndpointSlices.Sync(f.Client, names.Read);
        }
        async Task<V1Pod[]> Readers() => (await f.Client.ListAsync<V1Pod>())
            .Where(p => p.Metadata.Labels[WorkloadLabels.Tier] == "reader").ToArray();

        await TopologyFixture.ScaleReaders(f.Client, f.Target, 2);
        await f.Turn();
        await f.ReadyPods();
        for (int i = 0; i < 4; i++)
        {
            await f.Turn();
            await Sync();
        }
        var all = await Readers();
        Assert.Equal(cluster ? 6 : 2, all.Length);
        var stale = await f.Client.GetAsync<V1EndpointSlice>(new("ns", (cluster ? names.Client : names.Read) + "-slice"));
        stale.Metadata.Name += "-old";
        stale.Metadata.Uid = null;
        stale.Metadata.ResourceVersion = null;
        await f.Client.CreateAsync(stale);

        await TopologyFixture.ScaleReaders(f.Client, f.Target, 1);
        await f.Turn();
        await Sync();
        var retained = (await Readers()).Where(p => p.Metadata.Labels[WorkloadLabels.Serving] == "true").ToArray();
        Assert.Equal(all.Length / 2, retained.Length);
        await f.Turn();
        f.Clock.Advance(65);
        await f.Turn();
        Assert.Equal(all.Length, (await Readers()).Length);
        Assert.Contains(f.Events.Events, e => e.Reason == "ReaderDrainBlocked");
        await f.Client.DeleteAsync(stale);
        Assert.Equal(TimeSpan.FromSeconds(2), (await f.Turn()).RequeueAfter);
        f.Clock.Advance(1);
        var current = await f.Client.GetAsync<V1EndpointSlice>(new("ns", names.Read + "-slice"));
        await f.Client.DeleteAsync(current);
        await f.Turn();
        await Sync();
        Assert.Equal(TimeSpan.FromSeconds(2), (await f.Turn()).RequeueAfter);

        await TopologyFixture.ScaleReaders(f.Client, f.Target, 2);
        await f.Turn();
        await Sync();
        f.Clock.Advance(3);
        Assert.Equal(all.Length, (await Readers()).Length);
        await TopologyFixture.ScaleReaders(f.Client, f.Target, 1);
        await f.Turn();
        await Sync();
        Assert.Equal(TimeSpan.FromSeconds(2), (await f.Turn()).RequeueAfter);
        var scheme = ((IKubeClient)f.Client).Scheme;
        ControllerRuntime.Reconcile.IReconciler restarted = cluster
            ? new ValkeyClusterReconciler(f.Client, scheme, probe: f, timeProvider: f.Clock, transport: f.Wire)
            : new ValkeySentinelReconciler(f.Client, scheme, probe: f, timeProvider: f.Clock, transport: f.Wire);
        f.Clock.Advance(3);
        Assert.Equal(TimeSpan.FromSeconds(2), (await restarted.ReconcileAsync(new(TopologyFixture.Key))).RequeueAfter);
        Assert.Equal(all.Length, (await Readers()).Length);
        f.Clock.Advance(2);
        for (int i = 0; i < all.Length + 2; i++) await restarted.ReconcileAsync(new(TopologyFixture.Key));
        Assert.Equal(retained.Select(p => p.Metadata.Uid).Order(), (await Readers()).Select(p => p.Metadata.Uid).Order());
    }
}
