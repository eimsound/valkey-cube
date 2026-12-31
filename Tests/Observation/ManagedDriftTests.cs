using k8s.Models;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Observation;

public sealed class ManagedDriftTests
{
    private static async Task<bool> Drift(ObservationFixture f) =>
        (await f.ObserveCluster()).Shards[0].Members.Single().PodTemplateDrifted;

    private static V1Pod AddPrimary(ObservationFixture f)
    {
        f.Add(new(MemberRole.Primary, 0, 1, 0), ObservationFixture.Ip(0));
        return f.Objects.OfType<V1Pod>().Single();
    }

    [Fact]
    public async Task AdmissionDefaultsAndRuntimeLabelsDoNotCauseRolls()
    {
        var f = new ObservationFixture(populate: false);
        var pod = AddPrimary(f);
        pod.Metadata.Labels[WorkloadLabels.Role] = "replica";
        pod.Metadata.Labels[WorkloadLabels.Serving] = "true";
        pod.Metadata.Labels["mesh"] = "enabled";
        pod.Metadata.Annotations["injected"] = "yes";
        pod.Spec.ImagePullSecrets = [new() { Name = "service-account-registry" }];
        pod.Spec.PriorityClassName = "global-default";
        pod.Spec.Tolerations = new[] { "not-ready", "unreachable" }.Select(key => new V1Toleration
        {
            Key = "node.kubernetes.io/" + key,
            OperatorProperty = "Exists",
            Effect = "NoExecute",
            TolerationSeconds = 300
        }).ToList();
        pod.Spec.Containers.Add(new() { Name = "proxy", Image = "proxy:latest" });
        Assert.False(await Drift(f));
        f.Cluster.Spec!.Pod.ImagePullPolicy = "Always";
        Assert.True(await Drift(f));
    }

    [Fact]
    public async Task ManagedMetadataAndPullSecretsDetectEditsAndRemovals()
    {
        var f = new ObservationFixture(populate: false);
        var spec = f.Cluster.Spec!.Pod;
        spec.PodAnnotations = new() { ["trace"] = "on" };
        spec.PodLabels = new() { ["team"] = "cache" };
        spec.ImagePullSecrets = ["one", "two"];
        var pod = AddPrimary(f);
        spec.ImagePullSecrets.Reverse();
        Assert.False(await Drift(f));
        pod.Metadata.Annotations["trace"] = "off";
        Assert.True(await Drift(f));
        pod.Metadata.Annotations["trace"] = "on";
        pod.Metadata.Labels.Remove("team");
        Assert.True(await Drift(f));
        pod.Metadata.Labels["team"] = "cache";
        spec.PodAnnotations.Clear();
        Assert.True(await Drift(f));
        spec.PodAnnotations["trace"] = "on";
        spec.PodLabels.Clear();
        Assert.True(await Drift(f));
        spec.PodLabels["team"] = "cache";
        Assert.False(await Drift(f));
        spec.ImagePullSecrets.Remove("one");
        Assert.True(await Drift(f));
        spec.ImagePullSecrets.Clear();
        Assert.True(await Drift(f));
    }

    [Fact]
    public async Task PlacementComparesSchedulingSemanticsAcrossDefaultsAndReordering()
    {
        var f = new ObservationFixture(populate: false);
        var placement = f.Target.Placement;
        placement.NodeSelector = new() { ["disk"] = "ssd" };
        placement.PriorityClassName = "db";
        placement.PreferredZones = ["a", "b", "c"];
        placement.Tolerations = [new() { Key = "dedicated", Value = "db" }, new() { Key = "pool", Value = "cache" }];
        var pod = AddPrimary(f);
        pod.Spec.Tolerations[0].OperatorProperty = "Equal";
        placement.Tolerations.Reverse();
        placement.PreferredZones.Reverse();
        Assert.False(await Drift(f));
        placement.NodeSelector["disk"] = "hdd";
        Assert.True(await Drift(f));
        placement.NodeSelector["disk"] = "ssd";
        placement.PriorityClassName = null;
        Assert.True(await Drift(f));
        placement.PriorityClassName = "db";
        placement.Tolerations[0].Effect = "NoSchedule";
        Assert.True(await Drift(f));
        placement.Tolerations[0].Effect = "";
        placement.SpreadMaxSkew++;
        Assert.True(await Drift(f));
        placement.SpreadMaxSkew--;
        var key = placement.TopologyKey;
        placement.TopologyKey = "rack";
        Assert.True(await Drift(f));
        placement.TopologyKey = key;
        Assert.False(await Drift(f));
        placement.PreferredZones[0] = "d";
        Assert.True(await Drift(f));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ExporterChecksOnlyManagedVariablesAndRequestedTlsCredentials(bool slots)
    {
        var f = new ObservationFixture(populate: false);
        f.Target.Metrics.Enabled = true;
        f.Target.Metrics.IncludeClusterSlotStats = slots;
        f.Target.Tls.RequireClientAuth = false;
        var pod = AddPrimary(f);
        V1Container Exporter() => pod.Spec.Containers.Single(c => c.Name == "exporter");
        var exporter = Exporter();
        exporter.ImagePullPolicy = "IfNotPresent";
        exporter.Env = exporter.Env.Reverse().ToList();
        exporter.Env.Add(new() { Name = "INJECTED", Value = "value" });
        Assert.Contains(exporter.Env, e => e.Name == "REDIS_EXPORTER_TLS_CA_CERT_FILE");
        Assert.DoesNotContain(exporter.Env, e => e.Name.StartsWith("REDIS_EXPORTER_TLS_CLIENT_", StringComparison.Ordinal));
        Assert.False(await Drift(f));
        f.Target.Metrics.IncludeClusterSlotStats = !slots;
        Assert.True(await Drift(f));
        f.Target.Metrics.IncludeClusterSlotStats = slots;
        V1SecretKeySelector Password() => Exporter().Env.Single(e => e.Name == "REDIS_PASSWORD").ValueFrom.SecretKeyRef;
        Password().Key = "wrong";
        Assert.True(await Drift(f));
        Password().Key = InternalUsers.Exporter;
        Assert.False(await Drift(f));
        Exporter().Env.Add(new() { Name = "REDIS_EXPORTER_TLS_CLIENT_KEY_FILE", Value = "obsolete" });
        Assert.True(await Drift(f));
    }

    [Fact]
    public async Task VoterIncludeChangesRollOnlyVoters()
    {
        var f = new ObservationFixture(cluster: false);
        var spec = f.Sentinel.Spec!;
        spec.SentinelConfig = new() { ["loglevel"] = "debug" };
        var changed = await f.ObserveSentinel();
        Assert.All(changed.Voters, m => Assert.True(m.StaticConfigDrifted));
        Assert.All(changed.Core, m => Assert.False(m.StaticConfigDrifted));
        spec.SentinelConfig.Clear();
        Assert.All((await f.ObserveSentinel()).Voters, m => Assert.False(m.StaticConfigDrifted));
        spec.Tls.AutoReloadIntervalSeconds++;
        changed = await f.ObserveSentinel();
        Assert.All(changed.Voters, m => Assert.True(m.StaticConfigDrifted));
        Assert.All(changed.Core, m => Assert.False(m.StaticConfigDrifted));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task MissingDataConfigRequiresProjectionWithoutBlockingProbes(bool cluster)
    {
        var f = new ObservationFixture(cluster);
        async Task<bool> Drifted()
        {
            if (cluster)
            {
                var view = await f.ObserveCluster();
                Assert.All(view.Shards.SelectMany(s => s.Members), m => Assert.NotNull(m.Live));
                return view.Artifacts.DataConfigDrifted;
            }
            var sentinel = await f.ObserveSentinel();
            Assert.All(sentinel.Core, m => Assert.NotNull(m.Live));
            return sentinel.Artifacts.DataConfigDrifted;
        }

        Assert.False(await Drifted());
        foreach (var tier in new[] { MemberTier.Core, MemberTier.Reader })
        {
            var key = PodBuilder.DataConfig(tier);
            var file = f.Acl.Data[key];
            f.Acl.Data.Remove(key);
            Assert.True(await Drifted());
            f.Acl.Data[key] = file;
            Assert.False(await Drifted());
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ConfigMapRequiresExactManagedFiles(bool cluster)
    {
        var f = new ObservationFixture(cluster, populate: false);
        async Task<bool> FilesDrifted() => (cluster ? (await f.ObserveCluster()).Artifacts :
            (await f.ObserveSentinel()).Artifacts).DataConfigDrifted;

        Assert.False(await FilesDrifted());
        var config = Assert.Single(f.Objects.OfType<V1ConfigMap>());
        f.Objects.Remove(config);
        Assert.True(await FilesDrifted());
        f.Objects.Add(config);
        config.Data.Remove(PodBuilder.Guard);
        config.Data["extra"] = "ignored";
        Assert.True(await FilesDrifted());
        config.Data[PodBuilder.Guard] = "wrong";
        Assert.True(await FilesDrifted());
        config.Data[PodBuilder.Guard] = StartupGuardScript.Script;
        Assert.False(await FilesDrifted());
        if (cluster) return;
        config.Data.Remove(PodBuilder.VoterConfig);
        Assert.True(await FilesDrifted());
        config.Data[PodBuilder.VoterConfig] = "wrong";
        Assert.True(await FilesDrifted());
    }
}
