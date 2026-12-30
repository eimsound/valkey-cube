using System.Text.Json.Nodes;
using k8s.Models;
using KubeMachinery.Serialization;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Workloads;

public sealed class BuilderTests
{
    internal static WorkloadTarget Target(bool cluster = true, string uid = "deployment-1")
    {
        V1ObjectMeta metadata = new() { Name = "cache", NamespaceProperty = "ns", Uid = uid };
        return cluster ? new(new ValkeyCluster { Metadata = metadata, Spec = new() }) :
            new(new ValkeySentinel { Metadata = metadata, Spec = new() });
    }

    [Fact]
    public void NamesAreIsolatedAndWithinBudget()
    {
        static IEnumerable<string> Names(WorkloadTarget target)
        {
            target.Metrics.Enabled = true;
            var n = target.Names;
            foreach (var service in ServiceBuilder.Build(target)) yield return service.Name!;
            foreach (var pdb in PdbBuilder.Build(target)) yield return pdb.Name!;
            foreach (var member in Members(n.IsCluster))
            {
                yield return n.Pod(member);
                yield return n.Pvc(member);
            }
            foreach (var name in new[] { n.Acl, n.Config, n.Certificate, n.Tls, n.ServiceMonitor }) yield return name;
        }
        var cluster = Names(Target()).ToList();
        var sentinel = Names(Target(false)).ToList();
        Assert.Empty(cluster.Intersect(sentinel));
        Assert.Contains("cache-vkc-s0-0-pvc-1", cluster);
        Assert.Contains("cache-vks-data-0", sentinel);
        Assert.Contains("cache-vks-read-0", sentinel);
        Assert.Contains("cache-vks-sent-0", sentinel);
        var c = new WorkloadNaming("ValkeyCluster", new string('a', 48));
        var s = new WorkloadNaming("ValkeySentinel", new string('a', 47));
        Assert.Equal(63, c.Pod(new(MemberRole.Replica, 99999, 1, 999)).Length);
        Assert.Equal(63, s.Pod(new(MemberRole.Sentinel, 999999, 1)).Length);
        Assert.Throws<ArgumentException>(() => c.Pod(new(MemberRole.Primary, 100000, 1, 999)));
        Assert.Throws<ArgumentException>(() => new WorkloadNaming(c.Kind, c.Name + "x"));
        Assert.Throws<ArgumentException>(() => new WorkloadNaming(s.Kind, s.Name + "x"));
        Assert.Equal(253, WorkloadNaming.Pvc(new string('a', 247), 1).Length);
        Assert.Throws<ArgumentException>(() => WorkloadNaming.Pvc(new string('a', 248), 1));
        Assert.Throws<ArgumentException>(() => WorkloadNaming.Pvc("bad..name", 1));
        Assert.Equal("pod.peers.ns.svc.cluster.local", WorkloadNaming.PodFqdn("pod", "peers", "ns"));
    }

    private static IEnumerable<WorkloadMember> Members(bool cluster)
    {
        yield return new(MemberRole.Primary, 0, 1, cluster ? 0 : null);
        yield return new(MemberRole.Replica, 1, 1, cluster ? 0 : null);
        yield return new(MemberRole.Reader, 0, 1);
        if (cluster) yield return new(MemberRole.Primary, 2, 1, 1);
        else yield return new(MemberRole.Sentinel, 0, 1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ScaleServicesAndBudgetsAreDisjointByRoleAndTarget(bool cluster)
    {
        var target = Target(cluster);
        var names = target.Names;
        var selector = WorkloadLabels.FormatReaderSelector(names.Kind, names.Name);
        Assert.Equal($"valkey-cube.io/kind={names.Kind},valkey-cube.io/target=cache,valkey-cube.io/tier=reader", selector);
        var reader = selector.Split(',').Select(x => x.Split('=')).ToDictionary(x => x[0], x => x[1]);
        var budgets = PdbBuilder.Build(target).ToList();
        Assert.Equal(cluster ? 3 : 2, budgets.Count);
        foreach (var pdb in budgets)
        {
            var json = JsonNode.Parse(KubeJsonSerializer.Serialize(pdb, pdb.GetType()))!;
            Assert.Equal(cluster ? 1 : 2, json["spec"]!["minAvailable"]!.GetValue<int>());
            Assert.Null(pdb.Spec!.MaxUnavailable);
        }
        var services = ServiceBuilder.Build(target).ToDictionary(s => s.Name!, s => s.Spec!);
        Assert.Equal("None", services[names.Peers].ClusterIP);
        Assert.True(services[names.Peers].PublishNotReadyAddresses);
        foreach (var candidate in new[] { target, Target(!cluster) })
            foreach (var member in Members(candidate.Names.IsCluster))
            {
                var labels = WorkloadLabels.Member(candidate, member);
                bool Matches(Dictionary<string, string> terms) => terms.All(p => labels.GetValueOrDefault(p.Key) == p.Value);
                var same = candidate == target;
                Assert.Equal(same && member.Role == MemberRole.Reader, Matches(reader));
                Assert.Equal(same && member.Tier != MemberTier.Reader ? 1 : 0, budgets.Count(b => Matches(b.Spec!.Selector!.MatchLabels!)));
                Assert.Equal(same && member.Tier != MemberTier.Sentinel, Matches(services[names.Peers].Selector!));
                Assert.Equal(same && member.Role == MemberRole.Replica, Matches(services[names.Read].Selector!));
                if (!cluster) Assert.Equal(same && member.Role == MemberRole.Primary, Matches(services[names.Client].Selector!));
            }
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public void BusAndSlotStatsAreClusterOnlyAndSecretFilesArePrivate(bool cluster, bool slotStats)
    {
        var target = Target(cluster);
        target.Metrics.Enabled = true;
        target.Metrics.IncludeClusterSlotStats = slotStats;
        foreach (var service in ServiceBuilder.Build(target))
        {
            if (cluster && service.Name == target.Names.Peers)
                Assert.Contains(service.Spec!.Ports!, p => p.Name == "cluster-bus" && p.Port == 16379 && p.TargetPort?.ToString() == "16379");
            else
                Assert.DoesNotContain(service.Spec!.Ports!, p => p.Name == "cluster-bus" || p.Port == 16379);
        }

        foreach (var member in Members(cluster))
        {
            var spec = PodBuilder.Build(target, member, new("", "hash")).Spec!;
            var ports = spec.Containers![0].Ports!;
            if (cluster) Assert.Contains(ports, p => p.Name == "cluster-bus" && p.ContainerPort == 16379);
            else Assert.DoesNotContain(ports, p => p.Name == "cluster-bus" || p.ContainerPort == 16379);
            var env = spec.Containers.Single(c => c.Name == "exporter").Env!;
            const string flag = "REDIS_EXPORTER_INCL_CLUSTER_SLOT_STATS";
            if (cluster && slotStats) Assert.Contains(env, e => e.Name == flag && e.Value == "true");
            else Assert.DoesNotContain(env, e => e.Name == flag);

            var volumes = spec.Volumes!.ToDictionary(v => v.Name!);
            var source = volumes["config"].Projected!.Sources!.Single(s => s.Secret != null).Secret!;
            var voter = member.Tier == MemberTier.Sentinel;
            Assert.Equal(voter, source.Optional);
            var item = Assert.Single(source.Items!);
            Assert.Equal(voter ? "sentinel-bootstrap.conf" : "managed.conf", item.Path);
            Assert.Equal(288, item.Mode);
            Assert.Equal(288, Assert.Single(volumes["acl"].Secret!.Items!).Mode);
        }
    }

    [Fact]
    public void SecurePodProjectsOnlyTierFilesAndUsesSecretForExporter()
    {
        var t = Target(false);
        t.Sentinel!.SentinelPod = new()
        {
            PodLabels = new() { ["custom"] = "test", [WorkloadLabels.Tier] = "reader" },
            ImagePullSecrets = ["registry"],
            PodAnnotations = new() { [WorkloadLabels.StaticConfigHash] = "bogus" }
        };
        t.Sentinel.SentinelStorage = new() { Size = "2Gi" };
        t.Metrics.Enabled = true;
        t.Metrics.IncludeClusterSlotStats = true;
        t.Placement.PreferredZones = ["a", "b", "c"];
        var config = ValkeyConfigRenderer.RenderSentinelManaged(t.Sentinel);
        WorkloadMember member = new(MemberRole.Sentinel, 1, 2);
        var pod = PodBuilder.Build(t, member, config);
        var owner = Assert.Single(pod.Metadata!.OwnerReferences!);
        Assert.True(owner.Controller);
        Assert.True(owner.BlockOwnerDeletion);
        Assert.Equal("sentinel", pod.Metadata.Labels![WorkloadLabels.Tier]);
        Assert.Equal("test", pod.Metadata.Labels["custom"]);
        Assert.Equal(config.StaticHash, pod.Metadata.Annotations![WorkloadLabels.StaticConfigHash]);
        var spec = pod.Spec!;
        Assert.Equal(t.Names.SentinelPeers, spec.Subdomain);
        Assert.Equal(999, spec.SecurityContext!.FsGroup);
        Assert.Equal("RuntimeDefault", spec.SecurityContext.SeccompProfile!.Type);
        Assert.Equal("DoNotSchedule", Assert.Single(spec.TopologySpreadConstraints!).WhenUnsatisfiable);
        Assert.Equal(2, spec.Affinity!.PodAntiAffinity!.PreferredDuringSchedulingIgnoredDuringExecution!.Count);
        Assert.NotNull(spec.Affinity.NodeAffinity);
        Assert.All(spec.Containers!, c =>
        {
            Assert.True(c.SecurityContext!.ReadOnlyRootFilesystem);
            Assert.False(c.SecurityContext.AllowPrivilegeEscalation);
            Assert.Equal("ALL", Assert.Single(c.SecurityContext.Capabilities!.Drop!));
        });
        var exporter = spec.Containers!.Single(c => c.Name == "exporter");
        var env = exporter.Env!.ToDictionary(e => e.Name!);
        Assert.Equal("rediss://127.0.0.1:26379", env["REDIS_ADDR"].Value);
        Assert.Equal(InternalUsers.Exporter, env["REDIS_PASSWORD"].ValueFrom!.SecretKeyRef!.Key);
        Assert.DoesNotContain("REDIS_EXPORTER_INCL_CLUSTER_SLOT_STATS", env.Keys);
        var volumes = spec.Volumes!.ToDictionary(v => v.Name!);
        Assert.Equal(t.Names.Pvc(member), volumes["data"].PersistentVolumeClaim!.ClaimName);
        Assert.Equal("sentinel-users.acl", Assert.Single(volumes["acl"].Secret!.Items!).Key);
        Assert.Equal(365, volumes["config"].Projected!.Sources![0].ConfigMap!.Items![0].Mode);
        Assert.Equal(t.Names.Tls, volumes["tls"].Secret!.SecretName);
        Assert.Equal("2Gi", PvcBuilder.Build(t, member).Spec!.Resources!.Requests!["storage"].ToString());
    }
}
