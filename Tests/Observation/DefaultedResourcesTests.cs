using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Observation;

public sealed class DefaultedResourcesTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RequestsDefaultPerResourceWithoutHidingChanges(bool exporter)
    {
        var f = new ObservationFixture(populate: false);
        var spec = f.Cluster.Spec!;
        spec.Metrics.Enabled = exporter;
        var resources = new ValkeyResourceRequirements
        {
            Limits = new() { ["cpu"] = "1", ["memory"] = "1Gi" },
            Requests = new() { ["cpu"] = "250m" }
        };
        if (exporter) spec.Metrics.Resources = resources;
        else spec.Pod.Resources = resources;
        f.Add(new(MemberRole.Primary, 0, 1, 0), ObservationFixture.Ip(0));
        V1ResourceRequirements Actual() => f.Objects.OfType<V1Pod>().Single().Spec.Containers
            .Single(c => c.Name == (exporter ? "exporter" : "valkey")).Resources;
        async Task<bool> Drift() => (await f.ObserveCluster()).Shards[0].Members.Single().PodTemplateDrifted;

        Assert.False(await Drift());
        Actual().Requests["memory"] = new("1024Mi");
        Assert.False(await Drift());
        Assert.False(resources.Requests.ContainsKey("memory"));
        Actual().Requests["memory"] = new("512Mi");
        Assert.True(await Drift());
        Actual().Requests["memory"] = new("1Gi");
        Actual().Requests["cpu"] = new("1000m");
        Assert.True(await Drift());
        resources.Requests = null;
        Assert.False(await Drift());
        Actual().Limits["cpu"] = new("2");
        Assert.True(await Drift());
    }
}
