using Xunit;

namespace ValkeyCube.Tests.Controllers;

[Collection("Topology status")]
public sealed class UnplannedFailoverMetricsTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task FirstPrimaryChangeIncrementsFromZeroOnce(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        const string metric = "valkey_cube_unplanned_failovers_total";
        string series = $"{metric}{{kind=\"{f.Target.Names.Kind}\",name=\"db\",namespace=\"ns\"}}";

        void AssertCount(int expected)
        {
            var lines = f.Registry.ScrapePrometheusText().Split('\n');
            Assert.Contains($"# TYPE {metric} counter", lines);
            Assert.Equal($"{series} {expected}", Assert.Single(lines, l => l.StartsWith(metric + "{")));
        }

        await f.Bootstrap();
        AssertCount(0);
        if (cluster) f.PromoteReplica();
        else f.Failover = true;
        await f.Turn();
        AssertCount(1);
        await f.Turn();
        AssertCount(1);
    }
}
