using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;
using ValkeyCube.Tests.Observation;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

public class SentinelReaderScaleToZeroTests
{
    [Fact]
    public async Task SuccessfulQuorumCheckDoesNotAuthorizeResetWithDisconnectedPeers()
    {
        using var f = new TopologyFixture(false);
        await f.Bootstrap();
        bool disconnected = true;
        f.VoterView = (index, view) => view with
        {
            Replicas = index == 3 ? [new("old-reader", new("10.9.9.9", ValkeyConfigRenderer.DataPort),
                ["slave"], new Dictionary<string, string>())] : [],
            Sentinels = Enumerable.Range(3, 3).Where(i => i != index).Select(i =>
                new SentinelInstance($"voter-{i}", new(ObservationFixture.Ip(i), ValkeyConfigRenderer.SentinelPort),
                    disconnected && index == 4 && i == 5 ? ["sentinel", "disconnected"] : ["sentinel"],
                    new Dictionary<string, string>())).ToArray()
        };
        var before = f.Wire.Sent.ToArray();
        await f.Turn();
        Assert.Equal(before, f.Wire.Sent);
        Assert.Contains((await f.Sentinel()).Status!.Conditions!,
            c => c.Type == "Progressing" && c.Reason == "AwaitingSentinelQuorum");
        disconnected = false;
        await f.Turn();
        Assert.Equal("reset mymaster", Assert.Single(f.Wire.Sent.Skip(before.Length)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StalledReaderYieldsToVerifiedCoreBeforeEviction(bool replicaUnavailable)
    {
        using var f = new TopologyFixture(cluster: false);
        await f.Bootstrap();
        async Task<string[]> Selected(string service)
        {
            var selector = (await f.Client.GetAsync<V1Service>(new("ns", service))).Spec.Selector;
            var pods = await f.Client.ListAsync<V1Pod>(new() { LabelSelectorObject = new() { MatchLabels = selector } });
            return pods.Select(p => p.Metadata.Name).Order().ToArray();
        }

        var names = f.Target.Names;
        var primary = Assert.Single(await Selected(names.Client));
        var replicas = await Selected(names.Read);
        Assert.Equal(2, replicas.Length);
        var original = await f.Client.ListAsync<V1Pod>();
        await TopologyFixture.ScaleReaders(f.Client, f.Target, 1);
        await f.Turn();
        await f.ReadyPods();
        var reader = Assert.Single(await f.Client.ListAsync<V1Pod>(), p => p.Metadata.Labels[WorkloadLabels.Tier] == "reader");
        var readerIndex = original.Count;
        await f.Turn();
        Assert.Equal(replicas, await Selected(names.Read));
        await f.Turn();
        Assert.Equal([reader.Metadata.Name], await Selected(names.Read));

        var sent = f.Wire.Sent.ToArray();
        f.Unreachable.Add(readerIndex);
        var available = replicas;
        if (replicaUnavailable)
        {
            // The returning replica sorts ahead of the continuously published witness.
            var replica = original.Where(p => replicas.Contains(p.Metadata.Name))
                .OrderBy(p => p.Metadata.Uid, StringComparer.Ordinal).First();
            f.Unreachable.Add(int.Parse(replica.Metadata.Labels[WorkloadLabels.MemberId]));
            available = replicas.Where(name => name != replica.Metadata.Name).ToArray();
        }
        await TopologyFixture.ScaleReaders(f.Client, f.Target, 0);
        await f.Turn();
        Assert.Equal(available, await Selected(names.Read));
        Assert.Equal([primary], await Selected(names.Client));
        var pending = await f.Client.GetAsync<V1Pod>(new("ns", reader.Metadata.Name));
        Assert.Equal(reader.Metadata.Uid, pending.Metadata.Uid);
        Assert.Equal(WorkloadLabels.PendingRole, pending.Metadata.Labels[WorkloadLabels.Role]);
        Assert.Equal("false", pending.Metadata.Labels[WorkloadLabels.Serving]);

        await ReadEndpointSlices.Sync(f.Client, names.Read);
        await f.Turn();
        Assert.Contains(await f.Client.ListAsync<V1Pod>(), p => p.Metadata.Uid == reader.Metadata.Uid);
        f.Unreachable.Clear();
        Assert.Equal(TimeSpan.FromSeconds(2), (await f.Turn()).RequeueAfter);
        Assert.Equal(replicas, await Selected(names.Read));
        await ReadEndpointSlices.Sync(f.Client, names.Read);
        f.Clock.Advance(1);
        Assert.Equal(TimeSpan.FromSeconds(1), (await f.Turn()).RequeueAfter);
        Assert.Contains(await f.Client.ListAsync<V1Pod>(), p => p.Metadata.Uid == reader.Metadata.Uid);
        Assert.Equal([primary], await Selected(names.Client));
        f.Clock.Advance(1);
        await f.Turn();
        Assert.Equal(original.Select(p => p.Metadata.Uid).Order(),
            (await f.Client.ListAsync<V1Pod>()).Select(p => p.Metadata.Uid).Order());
        await f.Turn();
        var status = (await f.Sentinel()).Status!;
        Assert.Equal("Ready", status.Phase);
        Assert.Equal(0, status.ReadReplicas);
        Assert.Equal(0, status.ReadyReadReplicas);
        Assert.Equal(replicas, await Selected(names.Read));
        Assert.Equal([primary], await Selected(names.Client));
        Assert.Equal(sent, f.Wire.Sent);
    }
}
