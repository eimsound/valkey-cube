using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Webhooks.V1alpha1;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Webhooks.V1alpha1;

public sealed class TopologyValidationTests
{
    private static ValkeyCluster Cluster() => new()
    {
        Metadata = new() { Name = "db" },
        Spec = new() { Tls = new() { Enabled = false } }
    };

    private static ValkeySentinel Sentinel() => new()
    {
        Metadata = new() { Name = "db" },
        Spec = new() { Tls = new() { Enabled = false } }
    };

    private static async Task RejectBoth(ValkeyCluster cluster, ValkeySentinel sentinel, string field)
    {
        var c = new ValkeyClusterWebhook();
        var s = new ValkeySentinelWebhook();
        Assert.Contains(field, (await Assert.ThrowsAsync<InvalidOperationException>(() => c.ValidateCreateAsync(cluster))).Message);
        Assert.Contains(field, (await Assert.ThrowsAsync<InvalidOperationException>(() => s.ValidateCreateAsync(sentinel))).Message);
        await Assert.ThrowsAsync<InvalidOperationException>(() => c.ValidateUpdateAsync(Cluster(), cluster));
        await Assert.ThrowsAsync<InvalidOperationException>(() => s.ValidateUpdateAsync(Sentinel(), sentinel));
    }

    [Fact]
    public async Task FinalizerRemovalToleratesUnchangedHistoricalViolationsOnly()
    {
        var cluster = Cluster();
        var sentinel = Sentinel();
        cluster.Metadata.Finalizers = sentinel.Metadata.Finalizers = ["example.org/cleanup"];
        cluster.Metadata.DeletionTimestamp = sentinel.Metadata.DeletionTimestamp = DateTime.UtcNow;
        cluster.Spec.Placement.PreferredZones = [" "];
        sentinel.Metadata.Labels = new Dictionary<string, string> { [WorkloadLabels.Prefix + "legacy"] = "old" };
        var nextCluster = cluster.DeepCopy();
        var nextSentinel = sentinel.DeepCopy();
        nextCluster.Metadata.Finalizers = nextSentinel.Metadata.Finalizers = null;
        var cw = new ValkeyClusterWebhook();
        var sw = new ValkeySentinelWebhook();
        await cw.ValidateUpdateAsync(cluster, nextCluster);
        await sw.ValidateUpdateAsync(sentinel, nextSentinel);
        nextCluster.Spec.Persistence.AppendOnly = !cluster.Spec.Persistence.AppendOnly;
        nextSentinel.Metadata.Labels[WorkloadLabels.Prefix + "legacy"] = "new";
        await Assert.ThrowsAsync<InvalidOperationException>(() => cw.ValidateUpdateAsync(cluster, nextCluster));
        await Assert.ThrowsAsync<InvalidOperationException>(() => sw.ValidateUpdateAsync(sentinel, nextSentinel));
    }

    [Theory]
    [InlineData("SLOWLOG-max-len", "commandlog-slow-execution-max-len")]
    [InlineData("slowlog-log-slower-than", "COMMANDLOG-execution-slower-than")]
    [InlineData("timeout", "TIMEOUT")]
    public async Task RejectDuplicateDirectives(string first, string second)
    {
        var c = Cluster();
        var s = Sentinel();
        c.Spec.Config = s.Spec.Config = new() { [first] = "12", [second] = "13" };
        await RejectBoth(c, s, "spec.config");
        c.Spec.Config.Remove(second);
        await new ValkeyClusterWebhook().ValidateCreateAsync(c);
        await new ValkeySentinelWebhook().ValidateCreateAsync(s);
    }

    [Fact]
    public async Task ReservedLabelNamespaceIsRejectedOnAllUserLabels()
    {
        var c = Cluster();
        var s = Sentinel();
        Dictionary<string, string> labels = new() { [WorkloadLabels.Prefix + "custom"] = "value" };
        c.Metadata.Labels = s.Metadata.Labels = labels;
        await RejectBoth(c, s, "metadata.labels");
        c.Metadata.Labels = s.Metadata.Labels = null;
        c.Spec.Pod.PodLabels = s.Spec.Pod.PodLabels = labels;
        await RejectBoth(c, s, "spec.pod.podLabels");
        c.Spec.Pod.PodLabels = s.Spec.Pod.PodLabels = null;
        c.Spec.Metrics.ServiceMonitor = s.Spec.Metrics.ServiceMonitor = new() { AdditionalLabels = labels };
        await RejectBoth(c, s, "spec.metrics.serviceMonitor.additionalLabels");
        s.Spec.Metrics.ServiceMonitor = null;
        s.Spec.SentinelPod = new() { PodLabels = labels };
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => new ValkeySentinelWebhook().ValidateCreateAsync(s));
        Assert.Contains("spec.sentinelPod.podLabels", error.Message);
        labels.Clear();
        labels["example.org/role"] = "cache";
        await new ValkeySentinelWebhook().ValidateCreateAsync(s);
    }

    [Theory]
    [InlineData(false, "a", " ")]
    [InlineData(false, "", "b")]
    [InlineData(true)]
    [InlineData(true, "a")]
    [InlineData(true, "a", "b")]
    [InlineData(true, "a", "b", "a")]
    public async Task CheckExplicitZones(bool strict, params string[] zones)
    {
        var c = Cluster();
        var s = Sentinel();
        c.Spec.Placement = s.Spec.Placement = new() { StrictZoneQuorum = strict, PreferredZones = [.. zones] };
        await RejectBoth(c, s, "preferredZones");
        c.Spec.Placement.PreferredZones = strict ? null : ["a"];
        await new ValkeyClusterWebhook().ValidateCreateAsync(c);
        await new ValkeySentinelWebhook().ValidateCreateAsync(s);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AppendOnlyIsChosenAtCreation(bool enabled)
    {
        var c = Cluster();
        var s = Sentinel();
        c.Spec.Persistence.AppendOnly = s.Spec.Persistence.AppendOnly = enabled;
        var cw = new ValkeyClusterWebhook();
        var sw = new ValkeySentinelWebhook();
        await cw.ValidateCreateAsync(c);
        await sw.ValidateCreateAsync(s);
        var nextC = Cluster();
        var nextS = Sentinel();
        nextC.Spec.Persistence = nextS.Spec.Persistence = new() { AppendOnly = enabled, AppendFsync = "always" };
        await cw.ValidateUpdateAsync(c, nextC);
        await sw.ValidateUpdateAsync(s, nextS);
        nextC.Spec.Persistence.AppendOnly = !enabled;
        Assert.Contains("appendOnly", (await Assert.ThrowsAsync<InvalidOperationException>(() => cw.ValidateUpdateAsync(c, nextC))).Message);
        Assert.Contains("appendOnly", (await Assert.ThrowsAsync<InvalidOperationException>(() => sw.ValidateUpdateAsync(s, nextS))).Message);
    }
}
