using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

// The fixture's process-wide meters share target labels with the reconciler tests.
[CollectionDefinition("Topology status", DisableParallelization = true)]
public sealed class TopologyStatusCollection;

[Collection("Topology status")]
public sealed class TopologyStatusTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ClientPublicationIsIndependentOfReadAvailability(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        await f.Bootstrap();
        var slice = Assert.Single(await f.Client.ListAsync<V1EndpointSlice>(), s => s.Metadata.Name == f.Target.Names.Client + "-slice");
        // A serving replica alone is a valid Cluster discovery seed.
        var valid = cluster
            ? (await f.Client.GetAsync<V1EndpointSlice>(new("ns", f.Target.Names.Read + "-slice"))).Endpoints.First()
            : slice.Endpoints.First();
        slice.Endpoints = cluster ? [] : [valid, new()
        {
            Addresses = ["10.0.99.99"], Conditions = new() { Ready = true }
        }];
        await f.Client.UpdateAsync(slice);
        await f.Turn();
        var conditions = await Conditions(f);
        Check(conditions, "Ready", "False");
        Check(conditions, "ReadServiceAvailable", "True");
        Assert.Equal(cluster ? "AwaitingClientEndpoint" : "AwaitingPrimaryEndpoint", Check(conditions, "Progressing", "True").Reason);
        slice.Endpoints = [valid, valid];
        await f.Client.UpdateAsync(slice);
        await f.Turn();
        Check(await Conditions(f), "Ready", "True");
    }

    private static async Task<List<V1Condition>> Conditions(TopologyFixture f) =>
        f.Target.Cluster != null ? (await f.Cluster()).Status!.Conditions! : (await f.Sentinel()).Status!.Conditions!;

    private static V1Condition Check(List<V1Condition> conditions, string type, string status)
    {
        var condition = Assert.Single(conditions, c => c.Type == type);
        Assert.Equal(status, condition.Status);
        return condition;
    }

    private static async Task RemoveZones(TopologyFixture f)
    {
        foreach (var node in await f.Client.ListAsync<V1Node>())
        {
            node.Metadata.Labels.Remove(f.Target.Placement.TopologyKey);
            await f.Client.UpdateAsync(node);
        }
    }

    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 0)]
    [InlineData(false, 1)]
    [InlineData(true, 1)]
    public async Task FirstReadyWaitsForReadEndpointPublication(bool cluster, int readers)
    {
        using var f = new TopologyFixture(cluster);
        if (readers > 0) await TopologyFixture.ScaleReaders(f.Client, f.Target, readers);
        if (!cluster)
        {
            var root = await f.Sentinel();
            root.Spec!.Quorum = 3;
            await f.Client.UpdateAsync(root);
            f.VoterView = (_, view) => view with
            {
                Master = view.Master with { Fields = new Dictionary<string, string>(view.Master.Fields) { ["quorum"] = "3" } }
            };
        }
        await f.Start();
        await f.ReadyPods();
        await f.Turn();
        if (!cluster) await f.ReadyPods();
        await f.Turn();
        var granted = await Conditions(f);
        Check(granted, "Bootstrapping", "False");
        Check(granted, "Ready", "False");
        Check(granted, "ReadServiceAvailable", "False");

        var sent = f.Wire.Sent.ToArray();
        if (readers > 0)
        {
            await f.Turn();
            Assert.Equal("SwitchingToReaders", Check(await Conditions(f), "Progressing", "True").Reason);
        }
        var retry = await f.Turn();
        var waiting = await Conditions(f);
        Assert.Equal("Progressing", cluster ? (await f.Cluster()).Status!.Phase : (await f.Sentinel()).Status!.Phase);
        Check(waiting, "Ready", "False");
        Assert.Equal("AwaitingReadEndpoint", Check(waiting, "ReadServiceAvailable", "False").Reason);
        Assert.Equal("AwaitingReadEndpoint", Check(waiting, "Progressing", "True").Reason);
        Assert.Equal(TimeSpan.FromSeconds(1), retry.RequeueAfter);

        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Client);
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Read);
        await f.Turn();
        var ready = await Conditions(f);
        Check(ready, "Ready", "True");
        Assert.Equal(readers > 0 ? "ServingReaders" : "ServingCore", Check(ready, "ReadServiceAvailable", "True").Reason);
        Assert.Equal(sent, f.Wire.Sent);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnlyReadyEndpointsForCurrentVerifiedPodsCount(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        await f.Bootstrap();
        var slice = Assert.Single(await f.Client.ListAsync<V1EndpointSlice>(), s => s.Metadata.Name == f.Target.Names.Read + "-slice");
        var valid = slice.Endpoints[0];
        var pod = valid.TargetRef;
        slice.Endpoints =
        [
            new() { Addresses = valid.Addresses, TargetRef = pod, Conditions = new() { Ready = false } },
            new() { Addresses = valid.Addresses, TargetRef = pod, Conditions = new() },
            new() { Addresses = valid.Addresses, TargetRef = pod, Conditions = new() { Ready = true, Terminating = true } },
            new() { Addresses = valid.Addresses, TargetRef = pod, Conditions = new() { Ready = true, Serving = false } },
            new() { Addresses = ["10.99.99.99"], TargetRef = pod, Conditions = valid.Conditions },
            new() { Addresses = valid.Addresses, Conditions = valid.Conditions,
                TargetRef = new() { Kind = "Pod", Name = pod.Name, NamespaceProperty = pod.NamespaceProperty, Uid = "old" } }
        ];
        await f.Client.UpdateAsync(slice);
        async Task Pending()
        {
            await f.Turn();
            var conditions = await Conditions(f);
            Check(conditions, "Ready", "False");
            Assert.Equal("AwaitingReadEndpoint", Check(conditions, "ReadServiceAvailable", "False").Reason);
        }
        await Pending();

        var other = new V1EndpointSlice
        {
            Metadata = new()
            {
                Name = "other",
                NamespaceProperty = "ns",
                OwnerReferences = slice.Metadata.OwnerReferences,
                Labels = new Dictionary<string, string> { ["kubernetes.io/service-name"] = f.Target.Names.Client }
            },
            AddressType = slice.AddressType,
            Ports = slice.Ports,
            Endpoints = [valid]
        };
        await f.Client.CreateAsync(other);
        await Pending();
        other = await f.Client.GetAsync<V1EndpointSlice>(new("ns", "other"));
        other.Metadata.Labels["kubernetes.io/service-name"] = f.Target.Names.Read;
        other.Ports[0].Port = 6380;
        await f.Client.UpdateAsync(other);
        await Pending();
        other = await f.Client.GetAsync<V1EndpointSlice>(new("ns", "other"));
        other.Ports[0].Port = ValkeyConfigRenderer.DataPort;
        await f.Client.UpdateAsync(other);
        await f.Turn();
        Check(await Conditions(f), "Ready", "True");
        Check(await Conditions(f), "ReadServiceAvailable", "True");
    }

    [Fact]
    public async Task FullQuorumReportsDeferredCleanupWithoutRetriesOrRepeatedWrites()
    {
        using var f = new TopologyFixture(false);
        var root = await f.Sentinel();
        root.Spec!.Quorum = 3;
        await f.Client.UpdateAsync(root);
        bool stale = false;
        f.VoterView = (_, view) => view with
        {
            Master = view.Master with { Fields = new Dictionary<string, string>(view.Master.Fields) { ["quorum"] = "3" } },
            Replicas = stale ? [new("old-reader", new("10.9.9.9", ValkeyConfigRenderer.DataPort), ["slave"],
                new Dictionary<string, string>())] : []
        };
        await f.Bootstrap();
        stale = true;
        Assert.Equal(TimeSpan.FromSeconds(15), (await f.Turn()).RequeueAfter);
        root = await f.Sentinel();
        Assert.Equal("Ready", root.Status!.Phase);
        var warning = Check(root.Status.Conditions!, "Degraded", "True");
        Assert.Equal("SentinelCleanupDeferred", warning.Reason);
        Assert.Contains("quorum", warning.Message);
        var events = f.Events.Events.Count;
        f.Clock.Advance(15);
        Assert.Equal(TimeSpan.FromSeconds(15), (await f.Turn()).RequeueAfter);
        Assert.Equal(root.Metadata.ResourceVersion, (await f.Sentinel()).Metadata.ResourceVersion);
        Assert.Equal(events, f.Events.Events.Count);
        Assert.DoesNotContain(f.Wire.Sent, command => command.StartsWith("reset "));
        stale = false;
        await f.Turn();
        Check(await Conditions(f), "Degraded", "False");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task OptionalZonesAllowReadyWithoutNodeLabels(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        if (cluster)
        {
            var root = await f.Cluster();
            root.Spec!.Placement.StrictZoneQuorum = false;
            await f.Client.UpdateAsync(root);
        }
        else
        {
            var root = await f.Sentinel();
            root.Spec!.Placement.StrictZoneQuorum = false;
            root.Spec.Placement.PreferredZones = [];
            await f.Client.UpdateAsync(root);
        }
        await RemoveZones(f);
        await f.Bootstrap();
        var conditions = await Conditions(f);
        Check(conditions, "Ready", "True");
        Check(conditions, "Progressing", "False");
        Check(conditions, "Paused", "False");
        Check(conditions, "Degraded", "False");
        Check(conditions, "Bootstrapping", "False");
        Assert.Equal("ServingCore", Check(conditions, "ReadServiceAvailable", "True").Reason);
        Assert.Equal(6, conditions.Select(c => c.Reason).Distinct().Count());
        Assert.Equal(6, conditions.Select(c => c.Message).Distinct().Count());
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task InitializedButDegradedClearsBootstrapAndKeepsFailureAlongsideWarnings(bool cluster, bool strict)
    {
        using var f = new TopologyFixture(cluster);
        var placement = new ValkeyPlacementSpec
        {
            StrictZoneQuorum = strict,
            PreferredZones = strict ? null : ["zone0", "zone1", "zone2"]
        };
        if (cluster)
        {
            var root = await f.Cluster();
            root.Spec!.Placement = placement;
            root.Spec.Metrics = new() { Enabled = true, ServiceMonitor = new() { Enabled = true } };
            await f.Client.UpdateAsync(root);
        }
        else
        {
            var root = await f.Sentinel();
            root.Spec!.Placement = placement;
            root.Spec.Metrics = new() { Enabled = true, ServiceMonitor = new() { Enabled = true } };
            await f.Client.UpdateAsync(root);
        }

        await f.Start();
        var initial = await Conditions(f);
        Check(initial, "Bootstrapping", "True");
        Check(initial, "Progressing", "True");
        Assert.Equal("ServiceMonitorUnavailable", Check(initial, "Degraded", "True").Reason);
        await f.ReadyPods();
        await f.Turn();
        if (!cluster) await f.ReadyPods();
        await RemoveZones(f);
        f.Clock.Advance(10);
        await f.Turn();
        var degraded = await Conditions(f);
        Assert.Contains("zone unknown", Check(degraded, "Ready", "False").Message);
        Check(degraded, "Progressing", "False");
        Check(degraded, "Paused", "False");
        var failure = Check(degraded, "Degraded", "True");
        Assert.Contains("zone unknown", failure.Message);
        Assert.Contains("ServiceMonitorUnavailable", failure.Message);
        Assert.Equal("Degraded", failure.Reason);
        Check(degraded, "Bootstrapping", "False");
        foreach (var condition in degraded)
        {
            var previous = initial.Single(c => c.Type == condition.Type);
            Assert.Equal(previous.Status == condition.Status ? previous.LastTransitionTime : f.Clock.GetUtcNow().UtcDateTime,
                condition.LastTransitionTime);
        }
        f.Clock.Advance(10);
        await f.Turn();
        Check(await Conditions(f), "Bootstrapping", "False");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CredentialFailureBeforeInitializationCanResumeBootstrap(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        var foreign = new V1Secret { Metadata = new() { Name = f.Target.Names.Acl, NamespaceProperty = "ns" } };
        await f.Client.CreateAsync(foreign);
        await f.Start();
        var blocked = await Conditions(f);
        Check(blocked, "Bootstrapping", "True");
        Check(blocked, "Progressing", "False");
        var failure = Check(blocked, "Degraded", "True");
        Assert.Equal("ForeignAclSecret", failure.Reason);
        Assert.Contains("belongs to another target", failure.Message);
        Assert.NotEqual(failure.Message, Check(blocked, "Paused", "False").Message);
        await f.Client.DeleteAsync(foreign);
        f.Clock.Advance(10);
        await f.Turn();
        var resumed = await Conditions(f);
        Check(resumed, "Progressing", "True");
        Assert.Equal(Check(blocked, "Bootstrapping", "True").LastTransitionTime,
            Check(resumed, "Bootstrapping", "True").LastTransitionTime);
        Assert.NotEmpty(await f.Client.ListAsync<V1Pod>());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PausingAfterProvisioningRetainsBootstrapUntilInitialized(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        async Task Pause(bool paused)
        {
            if (cluster)
            {
                var root = await f.Cluster();
                root.Spec!.Maintenance.Paused = paused;
                await f.Client.UpdateAsync(root);
            }
            else
            {
                var root = await f.Sentinel();
                root.Spec!.Maintenance.Paused = paused;
                await f.Client.UpdateAsync(root);
            }
            await f.Turn();
        }

        await f.Start();
        await f.ReadyPods();
        await Pause(true);
        var paused = await Conditions(f);
        Assert.Equal("MaintenancePaused", Check(paused, "Paused", "True").Reason);
        Check(paused, "Bootstrapping", "True");
        Check(paused, "Progressing", "False");
        Assert.Empty(f.Wire.Sent);
        await Pause(false);
        if (!cluster) await f.ReadyPods();
        await f.Turn();
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Client);
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Read);
        await f.Turn();
        var ready = await Conditions(f);
        Check(ready, "Ready", "True");
        Check(ready, "Bootstrapping", "False");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PartialSlotAssignmentResumesAfterFailureOrPause(bool pause)
    {
        using var f = new TopologyFixture();
        await f.Start();
        var started = Check(await Conditions(f), "Bootstrapping", "True").LastTransitionTime;
        await f.ReadyPods();
        f.Clock.Advance(10);
        f.Wire.Unreachable = "db-vkc-s1-0";
        await f.Turn();
        Assert.Equal("Degraded", (await f.Cluster()).Status!.Phase);
        Assert.Equal("add 0-5461", Assert.Single(f.Wire.Sent, s => s.StartsWith("add ")));
        f.Wire.Nodes![0] = f.Wire.Nodes[0] with { Slots = [new(0, 5461)] };
        f.Wire.Unreachable = null;
        var partial = await new ClusterObserver(f.Client, f).ObserveAsync(await f.Cluster());
        Assert.Equal(5462, partial.AssignedSlotCount);
        Assert.Equal(TopologyHealthVerdict.Degraded, partial.Health);
        if (pause)
        {
            var root = await f.Cluster();
            root.Spec!.Maintenance.Paused = true;
            await f.Client.UpdateAsync(root);
            await f.Turn();
            root = await f.Cluster();
            Assert.Equal("Paused", root.Status!.Phase);
            root.Spec!.Maintenance.Paused = false;
            await f.Client.UpdateAsync(root);
        }
        f.Clock.Advance(10);
        await f.Turn();
        Assert.Equal(["add 0-5461", "add 5462-10922", "add 10923-16383"],
            f.Wire.Sent.Where(s => s.StartsWith("add ")));
        Assert.Equal(started, Check(await Conditions(f), "Bootstrapping", "True").LastTransitionTime);
        f.Clock.Advance(10);
        await f.Turn();
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Client);
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Read);
        await f.Turn();
        Assert.Equal("Ready", (await f.Cluster()).Status!.Phase);
        Assert.Equal(f.Clock.GetUtcNow().UtcDateTime, Check(await Conditions(f), "Bootstrapping", "False").LastTransitionTime);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UnknownClusterCannotAuthorizeSlotAssignmentWhenProbesRecover(bool nullStatus)
    {
        using var f = new TopologyFixture();
        await f.Start();
        await f.ReadyPods();
        var root = await f.Cluster();
        root.Status = nullStatus ? null : new();
        await f.Client.Status().UpdateAsync(root);
        f.Unreachable.UnionWith(Enumerable.Range(0, 6));
        for (int i = 0; i < 2; i++)
        {
            var observed = await new ClusterObserver(f.Client, f).ObserveAsync(await f.Cluster());
            Assert.Equal(TopologyHealthVerdict.Unknown, observed.Health);
            await f.Turn();
            var conditions = await Conditions(f);
            Assert.Equal("AmbiguousTopology", Check(conditions, "Degraded", "True").Reason);
            Check(conditions, "Bootstrapping", "False");
            f.Clock.Advance(10);
        }
        f.Unreachable.Clear();
        f.Wire.Nodes![0] = f.Wire.Nodes[0] with { Slots = [new(0, 5461)] };
        for (int i = 0; i < 2; i++)
        {
            await f.Turn();
            Assert.Empty(f.Wire.Sent);
            Check(await Conditions(f), "Bootstrapping", "False");
        }
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task QuorumLossWithoutHistoryStaysUnknownAcrossRetries(bool nullStatus, bool splitFirst)
    {
        using var f = new TopologyFixture(false);
        await f.Bootstrap();
        var root = await f.Sentinel();
        root.Status = nullStatus ? null : new();
        await f.Client.Status().UpdateAsync(root);
        int sent = f.Wire.Sent.Count;
        f.SplitVotes = splitFirst;
        if (!splitFirst) f.Unreachable.UnionWith([4, 5]);
        for (int i = 0; i < 3; i++)
        {
            var observed = await new SentinelObserver(f.Client, f).ObserveAsync(await f.Sentinel());
            Assert.Equal(TopologyHealthVerdict.Unknown, observed.Health);
            Assert.Contains(splitFirst && i == 0 ? "Sentinels disagree" : "Insufficient non-tilted voters", observed.Reasons);
            await f.Turn();
            var conditions = await Conditions(f);
            Assert.Equal("AmbiguousTopology", Check(conditions, "Degraded", "True").Reason);
            Check(conditions, "Bootstrapping", "False");
            Assert.Equal(sent, f.Wire.Sent.Count);
            f.Unreachable.UnionWith([4, 5]);
            f.Clock.Advance(10);
        }
        f.SplitVotes = false;
        f.Unreachable.Clear();
        await f.Turn();
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Client);
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Read);
        await f.Turn();
        Check(await Conditions(f), "Ready", "True");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UntrackedSlotGapDoesNotBecomeBootstrapOnRetry(bool credentialError)
    {
        using var f = new TopologyFixture();
        await f.Start();
        await f.ReadyPods();
        f.Wire.Nodes![0] = f.Wire.Nodes[0] with { Slots = [new(0, 5461)] };
        var root = await f.Cluster();
        root.Status = new();
        await f.Client.Status().UpdateAsync(root);
        if (credentialError)
        {
            var secret = await f.Acl();
            var password = secret.Data[InternalUsers.Operator];
            secret.Data.Remove(InternalUsers.Operator);
            await f.Client.UpdateAsync(secret);
            await f.Turn();
            await f.Turn();
            Assert.Equal("InvalidAclSecret", Check(await Conditions(f), "Degraded", "True").Reason);
            secret = await f.Acl();
            secret.Data[InternalUsers.Operator] = password;
            await f.Client.UpdateAsync(secret);
        }
        for (int i = 0; i < 2; i++)
        {
            await f.Turn();
            Assert.Empty(f.Wire.Sent);
            Check(await Conditions(f), "Bootstrapping", "False");
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task InterruptedSentinelSetupEndsOnFirstConsensus(bool pause)
    {
        using var f = new TopologyFixture(false);
        await f.Start();
        await f.ReadyPods();
        await f.Turn();
        var started = Check(await Conditions(f), "Bootstrapping", "True").LastTransitionTime;
        await f.ReadyPods();
        f.SplitVotes = true;
        var root = await f.Sentinel();
        root.Spec!.Maintenance.Paused = pause;
        await f.Client.UpdateAsync(root);
        f.Clock.Advance(10);
        await f.Turn();
        root = await f.Sentinel();
        Assert.Equal(pause ? "Paused" : "Degraded", root.Status!.Phase);
        Assert.Equal(started, Check(root.Status.Conditions!, "Bootstrapping", "True").LastTransitionTime);
        root.Spec!.Maintenance.Paused = false;
        await f.Client.UpdateAsync(root);
        f.SplitVotes = false;
        f.Clock.Advance(10);
        await f.Turn();
        var resumed = (await f.Sentinel()).Status!;
        Assert.Equal("db-vks-data-0", resumed.CurrentPrimary);
        Assert.Equal("Progressing", resumed.Phase);
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Client);
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Read);
        await f.Turn();
        Assert.Equal("Ready", (await f.Sentinel()).Status!.Phase);
        Assert.Equal(f.Clock.GetUtcNow().UtcDateTime, Check(resumed.Conditions!, "Bootstrapping", "False").LastTransitionTime);
    }

    [Fact]
    public async Task StaggeredVotersKeepBootstrapUntilFirstConsensus()
    {
        using var f = new TopologyFixture(false);
        await f.Start();
        await f.ReadyPods();
        await f.Turn();
        var started = Check(await Conditions(f), "Bootstrapping", "True").LastTransitionTime;
        await f.ReadyPods(readyVoters: 1);
        int sent = f.Wire.Sent.Count;
        for (int i = 0; i < 2; i++)
        {
            f.Clock.Advance(10);
            await f.Turn();
            var status = (await f.Sentinel()).Status!;
            Assert.Equal(1, status.ReadySentinels);
            Assert.Null(status.CurrentPrimary);
            Assert.Equal("Bootstrapping", status.Phase);
            Assert.Equal(started, Check(status.Conditions!, "Bootstrapping", "True").LastTransitionTime);
            Assert.Equal(sent, f.Wire.Sent.Count);
        }
        await f.ReadyPods(readyVoters: 2);
        f.Clock.Advance(10);
        await f.Turn();
        var consensus = (await f.Sentinel()).Status!;
        Assert.Equal("db-vks-data-0", consensus.CurrentPrimary);
        Assert.Equal("Progressing", consensus.Phase);
        var completed = Check(consensus.Conditions!, "Bootstrapping", "False").LastTransitionTime;
        Assert.Equal(f.Clock.GetUtcNow().UtcDateTime, completed);
        await f.ReadyPods();
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Client);
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Read);
        f.Clock.Advance(10);
        await f.Turn();
        Assert.Equal("Ready", (await f.Sentinel()).Status!.Phase);
        Assert.Equal(completed, Check(await Conditions(f), "Bootstrapping", "False").LastTransitionTime);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StaleBootstrapCannotReopenAfterLossOfProbes(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        await f.Bootstrap();
        if (cluster)
        {
            var root = await f.Cluster();
            root.Status!.Phase = "Degraded";
            root.Status.Conditions!.Single(c => c.Type == "Bootstrapping").Status = "True";
            await f.Client.Status().UpdateAsync(root);
        }
        else
        {
            var root = await f.Sentinel();
            root.Status!.Phase = "Degraded";
            root.Status.Conditions!.Single(c => c.Type == "Bootstrapping").Status = "True";
            await f.Client.Status().UpdateAsync(root);
        }
        f.Unreachable.UnionWith(Enumerable.Range(0, 6));
        var sent = f.Wire.Sent.Count;
        for (int i = 0; i < 2; i++)
        {
            await f.Turn();
            var conditions = await Conditions(f);
            Check(conditions, "Bootstrapping", "False");
            Assert.Equal("AmbiguousTopology", Check(conditions, "Degraded", "True").Reason);
            Assert.Equal(sent, f.Wire.Sent.Count);
        }
    }
}
