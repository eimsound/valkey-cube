using ValkeyCube.Observation;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Observation.ObservationFixture;

namespace ValkeyCube.Tests.Observation;

public sealed class MaxClientsTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ClampedLimitIsManagedOnlyWhileExplicit(bool cluster)
    {
        var f = new ObservationFixture(cluster);
        var node = f.Nodes[Ip(0)];
        f.Nodes[Ip(0)] = node with { Config = new Dictionary<string, string>(node.Config) { ["maxclients"] = "4064" } };
        var config = new Dictionary<string, string>();
        if (cluster) f.Cluster.Spec!.Config = config;
        else f.Sentinel.Spec!.Config = config;

        async Task<ObservedNodeRuntime> First() => (cluster
            ? (await f.ObserveCluster()).Shards[0].Members[0]
            : (await f.ObserveSentinel()).Core[0]).Live!;
        ManagedConfig Render() => cluster
            ? ValkeyConfigRenderer.RenderCluster(f.Cluster.Spec!, MemberTier.Core, f.Credentials)
            : ValkeyConfigRenderer.RenderSentinelData(f.Sentinel.Spec!, MemberTier.Core, f.Credentials);

        var initial = Render();
        Assert.DoesNotContain("maxclients", initial.Text);
        Assert.Empty((await First()).DynamicConfigDrift);
        config["MAXCLIENTS"] = "10000";
        Assert.Contains("maxclients 10000\n", Render().Text);
        Assert.Equal(initial.StaticHash, Render().StaticHash);
        Assert.Equal(new ConfigDriftEntry("4064", "10000"), (await First()).DynamicConfigDrift["maxclients"]);
        config["MAXCLIENTS"] = "4064";
        Assert.Empty((await First()).DynamicConfigDrift);
        config.Clear();
        Assert.Empty((await First()).DynamicConfigDrift);
        Assert.Equal(initial, Render());
    }
}
