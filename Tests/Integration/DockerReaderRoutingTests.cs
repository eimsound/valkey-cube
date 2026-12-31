using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Tests.Controllers;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Integration;

[Collection("Integration")]
public sealed class DockerReaderRoutingTests
{
    [DockerFact]
    public Task ClusterFixed() => Exercise(true, ValkeyReaderScaleModes.Fixed);

    [DockerFact]
    public Task ClusterDelegated() => Exercise(true, ValkeyReaderScaleModes.HpaDelegated);

    [DockerFact]
    public Task SentinelFixed() => Exercise(false, ValkeyReaderScaleModes.Fixed);

    [DockerFact]
    public Task SentinelDelegated() => Exercise(false, ValkeyReaderScaleModes.HpaDelegated);

    private static async Task Exercise(bool cluster, string mode)
    {
        await using var f = new DockerRuntime(cluster);
        var target = cluster ? new WorkloadTarget(await f.Cluster()) : new WorkloadTarget(await f.Sentinel());
        var names = target.Names;
        async Task<string?> Phase() => cluster ? (await f.Cluster()).Status?.Phase : (await f.Sentinel()).Status?.Phase;
        await f.Until(async () => await Phase() == "Ready");
        var password = (await f.Credentials()).OperatorPrimaryPassword;

        async Task<V1Pod[]> Selected(string service)
        {
            var selector = (await f.Read<V1Service>(service)).Spec.Selector;
            return (await f.Pods()).Where(p => p.Metadata.DeletionTimestamp == null &&
                p.Status.Conditions.Any(c => c.Type == "Ready" && c.Status == "True") &&
                selector.All(pair => p.Metadata.Labels.TryGetValue(pair.Key, out var value) && value == pair.Value)).ToArray();
        }

        var core = (await Selected(names.Read)).Select(p => p.Metadata.Uid).Order().ToArray();
        Assert.Equal(cluster ? 3 : 2, core.Length);
        foreach (int count in new[] { 2, 0 })
        {
            await TopologyFixture.ScaleReaders(f.Client, target, mode, count);
            await f.Until(async () =>
            {
                var selected = await Selected(names.Read);
                if (!cluster && selected.Length == 0)
                {
                    var db = await f.Sentinel();
                    var snapshot = await new SentinelObserver(f.Client, f.Probe).ObserveAsync(db);
                    Assert.Fail($"Scaling to {count}. {db.Status!.Operation?.Kind} {db.Status.Operation?.Phase} " +
                        string.Join(", ", db.Status.Conditions!.Where(c => c.Status == "True").Select(c => c.Reason + " " + c.Message)) +
                        " " + string.Join(", ", snapshot.Voters.Select(v =>
                            $"{v.Name} quorum={v.Live?.Vote?.QuorumAvailable} peers={v.Live?.Vote?.OtherSentinels.Count}")));
                }
                Assert.NotEmpty(selected);
                var clients = await Selected(names.Client);
                foreach (var pod in selected)
                {
                    using var replica = await DockerRuntime.Connect(pod, password);
                    var role = Assert.IsType<RoleInfo.Replica>(await replica.RoleAsync());
                    Assert.Equal("connected", role.State);
                    var info = (await replica.InfoAsync("replication")).Replication;
                    Assert.Equal("up", info.PrimaryLinkStatus);
                    Assert.False(info.SyncInProgress);
                    Assert.Equal(role.PrimaryEndpoint, info.PrimaryEndpoint);
                    Assert.Contains(clients, p => p.Status.PodIP == role.PrimaryEndpoint.Host &&
                        p.Metadata.Labels[WorkloadLabels.Role] == "primary");
                }
                if (await Phase() != "Ready") return false;
                if (count == 0)
                {
                    Assert.Equal(core, selected.Select(p => p.Metadata.Uid).Order());
                    Assert.DoesNotContain(await f.Pods(), p => p.Metadata.Labels[WorkloadLabels.Tier] == "reader");
                }
                else
                {
                    Assert.Equal(count, selected.Length);
                    Assert.All(selected, p => Assert.Equal("reader", p.Metadata.Labels[WorkloadLabels.Tier]));
                    if (!cluster)
                    {
                        // Wait for real Sentinel discovery. Removing readers before discovery
                        // misses the stale replica reports that trigger voter resets.
                        var observed = await new SentinelObserver(f.Client, f.Probe).ObserveAsync(await f.Sentinel());
                        return observed.Voters.All(v => selected.All(p =>
                            v.Live?.Vote?.Replicas.Any(r => r.Host == p.Status.PodIP) == true));
                    }
                }
                return true;
            // Simulate closely spaced watch events during removal and Sentinel rediscovery.
            }, pollMilliseconds: count == 0 ? 20 : 250);
        }

        // Lose direct primary evidence or Sentinel quorum during another scale-out.
        await TopologyFixture.ScaleReaders(f.Client, target, mode, 2);
        var unavailable = (await f.Pods()).Where(p => cluster
            ? p.Metadata.Labels[WorkloadLabels.Role] == "primary"
            : p.Metadata.Labels[WorkloadLabels.Tier] == "sentinel").Take(cluster ? 1 : 2).ToArray();
        foreach (var pod in unavailable)
        {
            pod.Status.PodIP = null;
            await f.Client.Status().UpdateAsync(pod);
        }
        await f.Topology.ReconcileAsync(new("ns", f.Target));
        Assert.Equal("Degraded", await Phase());
        Assert.Empty(await Selected(names.Read));
        Assert.Empty(await Selected(names.Client));
        Assert.DoesNotContain(await f.Pods(), p => p.Metadata.Labels[WorkloadLabels.Tier] == "reader");
    }
}
