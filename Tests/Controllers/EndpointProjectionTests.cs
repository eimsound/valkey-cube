using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Tests.Execution;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Controllers;

public class EndpointProjectionTests
{
    private static async Task<string[]> Endpoints(TopologyFixture f, string service)
    {
        var selector = (await f.Client.GetAsync<V1Service>(new("ns", service))).Spec.Selector;
        return (await f.Client.ListAsync<V1Pod>()).Where(p => selector.All(pair =>
            p.Metadata.Labels.TryGetValue(pair.Key, out var actual) && actual == pair.Value))
            .Select(p => p.Metadata.Name).Order().ToArray();
    }

    [Fact]
    public async Task PausedFailoverWithdrawsUnknownAndCompetingEndpointsWithoutDispatch()
    {
        using var f = new TopologyFixture(false);
        await f.Start();
        await f.ReadyPods();
        var names = f.Target.Names;
        Assert.Empty(await Endpoints(f, names.Client));
        Assert.Empty(await Endpoints(f, names.Read));
        await f.Turn();
        await f.ReadyPods();
        await f.Turn();
        Assert.Equal(["db-vks-data-0"], await Endpoints(f, names.Client));
        Assert.Equal(2, (await Endpoints(f, names.Read)).Length);
        var root = await f.Sentinel();
        root.Spec!.Maintenance.Paused = true;
        await f.Client.UpdateAsync(root);
        var sent = f.Wire.Sent.ToArray();
        f.Unreachable.Add(0);
        f.Failover = true;
        await f.Turn();
        Assert.Equal("Paused", (await f.Sentinel()).Status!.Phase);
        Assert.Equal(["db-vks-data-1"], await Endpoints(f, names.Client));
        Assert.Equal(["db-vks-data-2"], await Endpoints(f, names.Read));
        f.Unreachable.Clear();
        f.EmptyFormerPrimary = true;
        await f.Turn();
        Assert.Empty(await Endpoints(f, names.Client));
        Assert.Empty(await Endpoints(f, names.Read));
        Assert.Equal(sent, f.Wire.Sent);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ScaleThroughZeroReprojectsActualServiceEvenWhenStatusAlreadyChanged(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        await f.Bootstrap();
        async Task Scale(int count)
        {
            async Task SetScale<T>(T root) where T : class, k8s.IKubernetesObject<V1ObjectMeta>
            {
                var scale = f.Client.SubResource("scale");
                var desired = await scale.GetAsync<T, V1Scale>(root);
                desired.Spec.Replicas = count;
                await scale.UpdateAsync(root, desired, new() { FieldManager = "kube-controller-manager" });
            }
            if (cluster)
            {
                var root = await f.Cluster();
                root.Spec!.ReaderScaleMode = ValkeyReaderScaleModes.HpaDelegated;
                await f.Client.UpdateAsync(root);
                await SetScale(root);
            }
            else
            {
                var root = await f.Sentinel();
                root.Spec!.ReaderScaleMode = ValkeyReaderScaleModes.HpaDelegated;
                await f.Client.UpdateAsync(root);
                await SetScale(root);
            }
        }
        var service = f.Target.Names.Read;
        var initial = await Endpoints(f, service);
        Assert.NotEmpty(initial);
        await Scale(1);
        await f.Turn();
        Assert.Empty(await Endpoints(f, service));
        await f.ReadyPods();
        await f.Turn();
        var reader = Assert.Single(await f.Client.ListAsync<V1Pod>(), p => p.Metadata.Labels[WorkloadLabels.Tier] == "reader");
        Assert.Equal([reader.Metadata.Name], await Endpoints(f, service));
        await Scale(0);
        await f.Turn();
        Assert.Equal(initial, await Endpoints(f, service));
        await f.Turn();
        var live = await f.Client.GetAsync<V1Service>(new("ns", service));
        live.Spec.Selector[WorkloadLabels.Role] = "reader";
        await f.Client.UpdateAsync(live);
        await f.Turn();
        Assert.Equal(initial, await Endpoints(f, service));
    }

    [Theory]
    [InlineData("down", false, 6379)]
    [InlineData("up", true, 6379)]
    [InlineData("up", false, 6380)]
    public void BadLinkFailsVerificationAndWithdrawsReader(string link, bool syncing, int port)
    {
        var m = Node(null, 4, MemberTier.Reader) with { Serving = true };
        var reader = m.With(m.Runtime() with
        {
            PrimaryLinkStatus = link,
            SyncInProgress = syncing,
            PrimaryEndpoint = new(Address(null, 0), port)
        });
        var view = Sentinel() with { Readers = [reader] };
        var label = Assert.Single(EndpointProjection.Plan(null, view), s => s.Member.Tier == MemberTier.Reader);
        Assert.False(label.Serving);
        var command = new ReplicaOfStep(m.Name, reader.Runtime().RunId, new(Address(null, 0), 6379));
        var status = new ValkeySentinelStatus
        {
            Operation = new() { Kind = "ReaderScale", Phase = "Dispatched", CurrentStepId = command.StepId }
        };
        Blocked(Plan(view, new() { ReadReplicas = 1 }, new() { DispatchedStep = command }, status),
            PlanBlockKind.DispatchedOperationInFlight);
    }

    [Fact]
    public async Task SlotlessBootstrapCandidatesAreNotFailovers()
    {
        var f = new Fixture();
        var root = await f.Client.GetAsync<ValkeyCluster>(Fixture.Key);
        var policy = new TopologyPolicyTracker();
        PlanningPolicyContext Observe(ObservedClusterTopology view) =>
            policy.Observe(new(root, view), Now, null, false, false, null, null);
        Observe(Cluster(allocated: 0));
        Observe(Cluster() with { AssignedSlotCount = 5462, UnassignedSlotRanges = [new(5462, 16383)] });
        var initial = Observe(Cluster(promotedShard: 0));
        Assert.Empty(initial.FlapHistory);
        Assert.Null(initial.LastFailoverAt);
        Assert.Single(Observe(Cluster()).FlapHistory);
    }
}
