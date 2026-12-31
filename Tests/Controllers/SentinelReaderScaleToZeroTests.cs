using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Tests.Observation;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

public class SentinelReaderScaleToZeroTests
{
    [Theory]
    [InlineData(ValkeyReaderScaleModes.Fixed, false)]
    [InlineData(ValkeyReaderScaleModes.Fixed, true)]
    [InlineData(ValkeyReaderScaleModes.HpaDelegated, false)]
    [InlineData(ValkeyReaderScaleModes.HpaDelegated, true)]
    public async Task StalledReaderYieldsToVerifiedCoreBeforeEviction(string mode, bool replicaUnavailable)
    {
        using var f = new TopologyFixture(cluster: false);
        await f.Bootstrap();
        var root = await f.Sentinel();
        root.Spec!.ReaderScaleMode = mode;
        await f.Client.UpdateAsync(root);

        async Task Scale(int count)
        {
            var current = await f.Sentinel();
            if (mode == ValkeyReaderScaleModes.Fixed)
            {
                current.Spec!.ReadReplicas = count;
                await f.Client.UpdateAsync(current);
                return;
            }
            var scale = f.Client.SubResource("scale");
            var desired = await scale.GetAsync<ValkeySentinel, V1Scale>(current);
            desired.Spec.Replicas = count;
            await scale.UpdateAsync(current, desired, new() { FieldManager = "kube-controller-manager" });
        }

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
        await Scale(1);
        await f.Turn();
        await f.ReadyPods();
        var reader = Assert.Single(await f.Client.ListAsync<V1Pod>(), p => p.Metadata.Labels[WorkloadLabels.Tier] == "reader");
        // Give the reader a probe address distinct from every voter.
        var readerIndex = original.Count;
        reader.Status.PodIP = ObservationFixture.Ip(readerIndex);
        await f.Client.Status().UpdateAsync(reader);
        await f.Turn();
        Assert.Equal([reader.Metadata.Name], await Selected(names.Read));

        var sent = f.Wire.Sent.ToArray();
        f.Unreachable.Add(readerIndex);
        if (replicaUnavailable)
        {
            var replica = original.Single(p => p.Metadata.Name == replicas[0]);
            f.Unreachable.Add(int.Parse(replica.Metadata.Labels[WorkloadLabels.MemberId]));
        }
        await Scale(0);
        await f.Turn();
        Assert.Equal(replicaUnavailable ? replicas[1..] : replicas, await Selected(names.Read));
        Assert.Equal([primary], await Selected(names.Client));
        var pending = await f.Client.GetAsync<V1Pod>(new("ns", reader.Metadata.Name));
        Assert.Equal(reader.Metadata.Uid, pending.Metadata.Uid);
        Assert.Equal(WorkloadLabels.PendingRole, pending.Metadata.Labels[WorkloadLabels.Role]);
        Assert.Equal("false", pending.Metadata.Labels[WorkloadLabels.Serving]);

        await f.Turn();
        Assert.Contains(await f.Client.ListAsync<V1Pod>(), p => p.Metadata.Uid == reader.Metadata.Uid);
        f.Unreachable.Clear();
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
