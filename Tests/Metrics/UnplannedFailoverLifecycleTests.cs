using ControllerRuntime.Metrics;
using ValkeyCube.Metrics;
using ValkeyCube.Tests.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Metrics;

[Collection("Topology status")]
public sealed class UnplannedFailoverLifecycleTests
{
    private const string Metric = "valkey_cube_unplanned_failovers_total";
    private const string Cluster = Metric + "{kind=\"ValkeyCluster\",name=\"cache\",namespace=\"ns\"}";
    private const string Sentinel = Metric + "{kind=\"ValkeySentinel\",name=\"cache\",namespace=\"ns\"}";
    private static readonly ValkeyOperatorMetrics.Snapshot Ready =
        new(true, "Ready", null, null, 3, null, 0, 0, false, null);

    private static string[] Samples(MetricsRegistry registry) => registry.ScrapePrometheusText().Split('\n')
        .Where(l => l.StartsWith(Metric + "{")).Order().ToArray();

    [Fact]
    public void RemovalAndRecreationOnlyAffectTheMatchingTarget()
    {
        using var registry = new MetricsRegistry(ValkeyOperatorMetrics.MeterName);
        using var metrics = new ValkeyOperatorMetrics();
        var cluster = BuilderTests.Target();
        var sentinel = BuilderTests.Target(cluster: false);

        Assert.Empty(Samples(registry));
        metrics.Update(cluster, Ready);
        metrics.Update(sentinel, Ready);
        metrics.RecordUnplannedFailover(cluster);
        Assert.Equal([Cluster + " 1", Sentinel + " 0"], Samples(registry));

        metrics.Remove(cluster.Namespace, cluster.Names.Name, cluster.Names.Kind);
        Assert.Equal([Sentinel + " 0"], Samples(registry));
        metrics.Update(BuilderTests.Target(uid: "replacement"), Ready);
        Assert.Equal([Cluster + " 0", Sentinel + " 0"], Samples(registry));
    }

    [Fact]
    public void EventsBeforeFirstStatusSurviveUpdatesUntilUidChanges()
    {
        using var registry = new MetricsRegistry(ValkeyOperatorMetrics.MeterName);
        using var metrics = new ValkeyOperatorMetrics();
        var cluster = BuilderTests.Target();
        metrics.RecordUnplannedFailover(cluster);
        metrics.RecordUnplannedFailover(cluster);
        metrics.Update(cluster, Ready);
        Assert.Equal([Cluster + " 2"], Samples(registry));

        metrics.Update(BuilderTests.Target(uid: "replacement"), Ready);
        Assert.Equal([Cluster + " 0"], Samples(registry));
    }
}
