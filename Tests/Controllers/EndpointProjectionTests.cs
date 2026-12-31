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
    public async Task ScaleThroughZeroRequiresObservedOverlapAndRepairsSelectorDrift(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        await f.Bootstrap();
        async Task<string[]> ServingReaders() => (await f.Client.ListAsync<V1Pod>())
            .Where(p => p.Metadata.Labels[WorkloadLabels.Role] == "reader" && p.Metadata.Labels[WorkloadLabels.Serving] == "true")
            .Select(p => p.Metadata.Name).Order().ToArray();

        async Task<string> Reason(string type = "Progressing")
        {
            var conditions = cluster ? (await f.Cluster()).Status!.Conditions : (await f.Sentinel()).Status!.Conditions;
            return Assert.Single(conditions!, c => c.Type == type && c.Status == "True").Reason;
        }

        var service = f.Target.Names.Read;
        var initial = await Endpoints(f, service);
        Assert.Equal(cluster ? 3 : 2, initial.Length);
        await TopologyFixture.ScaleReaders(f.Client, f.Target, cluster ? 1 : 2);
        await f.Turn();
        Assert.Equal(initial, await Endpoints(f, service));
        Assert.Equal("AwaitingReader", await Reason("ReadServiceAvailable"));
        await f.Turn(); // Still pending.
        Assert.Equal(initial, await Endpoints(f, service));
        await f.ReadyPods();
        f.Unreachable.Add(7);
        if (cluster) f.Unreachable.Add(8);
        await f.Turn();
        Assert.Equal(initial, await Endpoints(f, service));
        var first = Assert.Single(await ServingReaders());
        await f.Turn();
        Assert.Equal([first], await Endpoints(f, service));
        Assert.Equal("SwitchingToReaders", await Reason());
        Assert.Equal("SwitchingToReaders", await Reason("ReadServiceAvailable"));
        f.Unreachable.Clear();
        await f.Turn();
        var readers = await ServingReaders();
        Assert.Equal(cluster ? 3 : 2, readers.Length);
        Assert.Equal(readers, await Endpoints(f, service));

        async Task AwaitingPublication()
        {
            var conditions = cluster ? (await f.Cluster()).Status!.Conditions : (await f.Sentinel()).Status!.Conditions;
            Assert.Contains(conditions!, c => c.Type == "Ready" && c.Status == "False");
            Assert.Contains(conditions!, c => c.Type == "ReadServiceAvailable" && c.Status == "False" &&
                c.Reason == "AwaitingReadEndpoint");
        }
        await AwaitingPublication();
        await ReadEndpointSlices.Sync(f.Client, service);
        await f.Turn();
        Assert.Equal("ServingReaders", await Reason("ReadServiceAvailable"));

        // With no selectable destination, preserve only the verified old route.
        f.Unreachable.UnionWith(cluster ? [1, 3, 5] : [1, 2]);
        await TopologyFixture.ScaleReaders(f.Client, f.Target, 0);
        await f.Turn();
        Assert.Equal(readers, await Endpoints(f, service));
        Assert.Equal("AwaitingCoreReplica", await Reason("ReadServiceAvailable"));
        f.Unreachable.Clear();
        await f.Turn();
        Assert.Equal(readers, await Endpoints(f, service));
        await f.Turn();
        Assert.Equal(initial, await Endpoints(f, service));
        Assert.Equal(readers, await ServingReaders());
        Assert.Equal("SwitchingToCore", await Reason());
        Assert.Equal("SwitchingToCore", await Reason("ReadServiceAvailable"));
        await f.Turn();
        await AwaitingPublication();
        Assert.Equal(readers, await ServingReaders());
        await ReadEndpointSlices.Sync(f.Client, service);
        await f.Turn();
        Assert.Empty(await ServingReaders());
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Client);
        Assert.Equal(TimeSpan.FromSeconds(2), (await f.Turn()).RequeueAfter);
        f.Clock.Advance(1.5);
        Assert.Equal(TimeSpan.FromMilliseconds(500), (await f.Turn()).RequeueAfter);
        Assert.Equal(readers.Length, (await f.Client.ListAsync<V1Pod>()).Count(p => p.Metadata.Labels[WorkloadLabels.Tier] == "reader"));
        f.Clock.Advance(0.5);
        for (int i = 0; i <= readers.Length * 2; i++)
        {
            await f.Turn();
            Assert.Equal(initial, await Endpoints(f, service));
            Assert.Empty(await ServingReaders());
        }
        Assert.Equal("Ready", cluster ? (await f.Cluster()).Status!.Phase : (await f.Sentinel()).Status!.Phase);
        Assert.DoesNotContain(await f.Client.ListAsync<V1Pod>(), p => p.Metadata.Labels[WorkloadLabels.Tier] == "reader");
        var live = await f.Client.GetAsync<V1Service>(new("ns", service));
        live.Spec.Selector[WorkloadLabels.Role] = "reader";
        await f.Client.UpdateAsync(live);
        await f.Turn();
        Assert.Equal(initial, await Endpoints(f, service));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ConflictingClaimsWithdrawBothServicesAndBlockReaderRetirement(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        await f.Bootstrap();
        await TopologyFixture.ScaleReaders(f.Client, f.Target, cluster ? 1 : 2);
        await f.Turn();
        await f.ReadyPods();
        await f.Turn();
        await f.Turn();
        var names = f.Target.Names;
        var readers = await Endpoints(f, names.Read);
        Assert.Equal(cluster ? 3 : 2, readers.Length);
        var commands = f.Wire.Sent.ToArray();
        await TopologyFixture.ScaleReaders(f.Client, f.Target, 0);
        f.SplitVotes = true;
        f.ClusterView = (_, view) =>
        {
            var nodes = view.Nodes.ToArray();
            nodes[1] = nodes[1] with { Flags = ["master"], Slots = nodes[0].Slots };
            return view with { Nodes = nodes };
        };
        await f.Turn();
        Assert.Empty(await Endpoints(f, names.Read));
        Assert.Empty(await Endpoints(f, names.Client));
        Assert.Equal(commands, f.Wire.Sent);
        Assert.Equal(readers, (await f.Client.ListAsync<V1Pod>()).Where(p => p.Metadata.Labels[WorkloadLabels.Tier] == "reader")
            .Select(p => p.Metadata.Name).Order());
        var conditions = cluster ? (await f.Cluster()).Status!.Conditions : (await f.Sentinel()).Status!.Conditions;
        var degraded = Assert.Single(conditions!, c => c.Type == "Degraded" && c.Status == "True");
        Assert.Equal("AmbiguousTopology", degraded.Reason);
        Assert.Contains(conditions!, c => c.Type == "ReadServiceAvailable" && c.Status == "False" && c.Reason == "UnsafeTopology");
        Assert.Contains(cluster ? "Conflicting primary slot claims" : "Sentinels disagree", degraded.Message);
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
        var label = Assert.Single(EndpointProjection.Plan(null, view, view.Readers.Count).Changes, s => s.Member.Tier == MemberTier.Reader);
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
