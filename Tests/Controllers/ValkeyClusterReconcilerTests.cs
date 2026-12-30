using ValkeyCube.Controllers;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Tests.Planning;
using ControllerRuntime.Client;
using ControllerRuntime.Reconcile;
using k8s.Models;
using KubeMachinery.Schema;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

public sealed class ValkeyClusterReconcilerTests
{
    [Fact]
    public async Task BootstrapAndStableStatus()
    {
        using var f = new TopologyFixture();
        Assert.Equal(ReconcileResult.Empty, await f.Controller.ReconcileAsync(new("ns", "gone")));
        await f.Bootstrap();
        var root = await f.Cluster();
        Assert.Equal(3, root.Status!.ReadyShards);
        Assert.Equal(6, root.Status.Members!.Count);
        Assert.Equal(WorkloadLabels.FormatReaderSelector("ValkeyCluster", "db"), root.Status.ReaderSelector);
        Assert.Equal(5, f.Wire.Sent.Count(s => s.StartsWith("meet ")));
        Assert.Equal(3, f.Wire.Sent.Count(s => s.StartsWith("add ")));
        Assert.Equal(3, f.Wire.Sent.Count(s => s.StartsWith("replicate ")));
        Assert.Equal("Succeeded", root.Status.Operation!.Phase);
        Assert.Contains(root.Metadata.ManagedFields, m => m.Manager == FieldManagers.OperationExecutor);
        var metrics = f.Registry.ScrapePrometheusText();
        Assert.Contains("valkey_cube_target_healthy", metrics);
        Assert.Contains("valkey_cube_ready_shards", metrics);
        Assert.Contains("valkey_cube_operations_total", metrics);
        Assert.Contains("valkey_cube_max_replication_lag_bytes", metrics);
        Assert.True((await f.Turn()).RequeueAfter > TimeSpan.Zero);
        Assert.Equal(root.Metadata.ResourceVersion, (await f.Cluster()).Metadata.ResourceVersion);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FinalizerWaitsForPodsBeforeEvaluatingRetention(bool delete)
    {
        using var f = new TopologyFixture();
        await f.Start();
        var root = await f.Cluster();
        if (delete)
        {
            root.Spec!.Storage.RetentionPolicy.WhenDeleted = "Delete";
            await f.Client.UpdateAsync(root);
        }
        var pod = (await f.Client.ListAsync<V1Pod>()).First();
        pod.Metadata.Finalizers = ["test/unmount"];
        await f.Client.UpdateAsync(pod);
        await f.Client.DeleteAsync(root);
        Assert.Equal(TimeSpan.FromSeconds(2), (await f.Turn()).RequeueAfter);
        Assert.Equal("Terminating", (await f.Cluster()).Status!.Phase);
        Assert.Equal(6, (await f.Client.ListAsync<V1PersistentVolumeClaim>()).Count);
        Assert.Empty(await f.Client.ListAsync<V1Service>());
        Assert.Empty(await f.Client.ListAsync<V1Secret>());
        Assert.Empty(await f.Client.ListAsync<V1ConfigMap>());
        Assert.Empty(await f.Client.ListAsync<V1PodDisruptionBudget>());
        Assert.DoesNotContain("valkey_cube_max_replication_lag_bytes{kind=\"ValkeyCluster\"", f.Registry.ScrapePrometheusText());
        Assert.False((await f.Turn()).IsZero);
        pod = Assert.Single(await f.Client.ListAsync<V1Pod>());
        pod.Metadata.Finalizers.Clear();
        await f.Client.UpdateAsync(pod);
        Assert.Equal(ReconcileResult.Empty, await f.Turn());
        Assert.Empty(await f.Client.ListAsync<ValkeyCluster>());
        Assert.Equal(delete ? 0 : 6, (await f.Client.ListAsync<V1PersistentVolumeClaim>()).Count);
        Assert.DoesNotContain(f.Registry.ScrapePrometheusText().Split('\n'),
            l => l.StartsWith("valkey_cube_target_phase_info{") && l.Contains("ValkeyCluster"));
    }

    [Fact]
    public async Task AdminRotationWaitsForPrimaryAuthenticationAndPrunesBothFilesAndRuntime()
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        var first = InternalCredentialBundle.FromSecret(await f.Acl());
        var root = await f.Cluster();
        root.Metadata.Annotations = new Dictionary<string, string> { ["valkey-cube.io/rotate-operator-credentials"] = "next" };
        await f.Client.UpdateAsync(root);
        f.Secondary = true;
        await f.Turn();
        var overlap = InternalCredentialBundle.FromSecret(await f.Acl());
        Assert.Equal(first.OperatorPrimaryPassword, overlap.OperatorSecondaryPassword);
        Assert.NotEqual(first.OperatorPrimaryPassword, overlap.OperatorPrimaryPassword);
        Assert.Equal(6, f.Wire.Sent.Count(s => s == "acl"));
        await f.Turn();
        Assert.Equal(overlap, InternalCredentialBundle.FromSecret(await f.Acl()));
        f.Secondary = false;
        await f.Turn();
        Assert.Null(InternalCredentialBundle.FromSecret(await f.Acl()).OperatorSecondaryPassword);
        await f.Turn();
        Assert.Equal(12, f.Wire.Sent.Count(s => s == "acl"));
        Assert.Equal("next", (await f.Acl()).Metadata.Annotations["valkey-cube.io/operator-rotation-token"]);
        Assert.Contains(f.Events.Events, e => e.Reason == "OperatorCredentialRotationStarted");
        Assert.Contains(f.Events.Events, e => e.Reason == "OperatorCredentialRotationCompleted");
    }

    [Fact]
    public async Task DriftRepairAndReplicaFirstRollingUpgrade()
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        f.Timeout = "77";
        await f.Turn();
        Assert.Contains("set timeout 0", f.Wire.Sent);
        f.Timeout = null;
        await f.Client.DeleteAsync(Assert.Single(await f.Client.ListAsync<V1ConfigMap>()));
        await f.Turn();
        Assert.Single(await f.Client.ListAsync<V1ConfigMap>());
        var root = await f.Cluster();
        root.Spec!.Pod.Image = "valkey/valkey:9.2.3";
        await f.Client.UpdateAsync(root);
        await f.Turn();
        Assert.Equal("RollingUpgrade", (await f.Cluster()).Status!.Operation!.Kind);
        var remaining = await f.Client.ListAsync<V1Pod>();
        Assert.Equal(5, remaining.Count);
        Assert.Equal(3, remaining.Count(p => p.Metadata.Labels[WorkloadLabels.Role] == "primary"));
        await f.Turn();
        Assert.Contains(await f.Client.ListAsync<V1Pod>(), p => p.Spec.Containers[0].Image == "valkey/valkey:9.2.3");
    }

    [Fact]
    public async Task FailbackWaitsForHealthyEvidenceAndVerifiesBeforeRepeating()
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        var root = await f.Cluster();
        root.Spec!.Placement.Failback.StabilizationSeconds = 30;
        root.Spec.Placement.Failback.CooldownSeconds = 10;
        await f.Client.UpdateAsync(root);
        f.PromoteReplica();
        await f.Turn();
        await f.Turn();
        Assert.DoesNotContain("failover", f.Wire.Sent);
        Assert.Contains("valkey_cube_unplanned_failovers_total", f.Registry.ScrapePrometheusText());
        f.Clock.Advance(31);
        await f.Turn();
        Assert.Equal("Failback", (await f.Cluster()).Status!.Operation!.Kind);
        await f.Turn();
        Assert.Single(f.Wire.Sent, s => s == "failover");
        f.Failover = false;
        f.Wire.Epoch++;
        await f.Turn();
        Assert.Equal("Succeeded", (await f.Cluster()).Status!.Operation!.Phase);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShardAutoscalingHonorsFieldOwnership(bool gitOps)
    {
        using var f = new TopologyFixture(spec: new()
        {
            Tls = new() { Enabled = false },
            ShardAutoscaling = new() { Enabled = true, ScaleOutStabilizationSeconds = 60 }
        });
        if (gitOps)
            await f.Client.ApplyAsync(ValkeyClusterApplyConfiguration.Create("db", "ns")
                .WithSpec(ValkeyClusterSpecApplyConfiguration.Create().WithShards(3)), new() { FieldManager = "gitops" });
        f.Used = 95;
        await f.Bootstrap();
        f.Clock.Advance(59);
        await f.Turn();
        Assert.Equal(3, (await f.Cluster()).Spec!.Shards);
        f.Clock.Advance(2);
        await f.Turn();
        var root = await f.Cluster();
        Assert.Equal(gitOps ? 3 : 5, root.Spec!.Shards);
        Assert.Contains(f.Events.Events, e => e.Reason == (gitOps ? "ShardAutoscalingConflict" : "ShardAutoscaled"));
        if (!gitOps) Assert.Contains(root.Metadata.ManagedFields, field => field.Manager == FieldManagers.ShardAutoscaler);
    }

    private sealed class Mapper(bool installed) : IRestMapper
    {
        public ValueTask<RestMapping?> TryMapAsync(GroupVersionKind gvk, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<RestMapping?>(installed ? new(gvk, new(gvk.Group, gvk.Version, gvk.Kind.ToLowerInvariant() + "s"), ResourceScope.Namespaced) : null);
        public ValueTask<RestMapping?> TryMapAsync(GroupVersionResource gvr, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public void Reset() { }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OptionalProjections(bool installed)
    {
        using var f = new TopologyFixture(mapper: new Mapper(installed), spec: new()
        {
            Tls = new() { Enabled = true, IssuerRef = new() { Name = "issuer" } },
            Metrics = new() { Enabled = true, ServiceMonitor = new() { Enabled = true } }
        });
        await f.Start();
        Assert.Equal(6, (await f.Client.ListAsync<V1Pod>()).Count);
        if (installed)
        {
            Assert.Single(await f.Client.ListAsync(EcosystemProjector.Certificate));
            Assert.Single(await f.Client.ListAsync(EcosystemProjector.ServiceMonitor));
            await f.Client.DeleteAsync(await f.Cluster());
            await f.Turn();
            Assert.Empty(await f.Client.ListAsync(EcosystemProjector.Certificate));
            Assert.Empty(await f.Client.ListAsync(EcosystemProjector.ServiceMonitor));
        }
        else
        {
            Assert.Contains((await f.Cluster()).Status!.Conditions!, c => c.Type == "Degraded" && c.Status == "True" &&
                c.Reason == "CertManagerUnavailable" && c.Message.Contains("ServiceMonitorUnavailable"));
            Assert.Contains(f.Events.Events, e => e.Reason == "ServiceMonitorUnavailable");
        }
    }

    [Fact]
    public async Task PolicyUsesKnownMemoryOnlyAndTracksPendingTlsAndRecovery()
    {
        using var f = new TopologyFixture();
        var root = await f.Cluster();
        var tracker = new TopologyPolicyTracker();
        var pending = Topology.Cluster(edit: m => m.With(m.Runtime() with
        {
            Memory = new(512, 600, null),
            TlsRotationStatus = TlsRotationStatus.PendingReload
        }));
        var now = f.Clock.GetUtcNow();
        var first = tracker.Observe(new ExecutionSnapshot(root, pending), now, null, true, false, "bad:1", null);
        Assert.Empty(first.UtilizationHistory);
        Assert.Null(first.Recovery);
        Assert.Equal(now, first.TlsPendingSince);
        root.Spec!.Pod.Resources = new() { Limits = new() { ["memory"] = "1Ki" } };
        var next = tracker.Observe(new(root, pending), now.AddSeconds(20), null, false, true, "member:2:pvc", null);
        Assert.Equal(50m, Assert.Single(next.UtilizationHistory).MemoryPercent);
        Assert.Equal(2, next.Recovery!.ExpectedIncarnation);
        Assert.Equal(now, next.TlsPendingSince);
        var last = tracker.Observe(new(root, Topology.Cluster()), now.AddSeconds(22), null, false, false, null, null);
        Assert.Null(last.TlsPendingSince);
    }
}
