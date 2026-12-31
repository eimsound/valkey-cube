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
        Assert.Contains(root.Status!.Conditions!, c => c.Type == "ReadServiceAvailable" && c.Status == "True" &&
            c.Reason == "ServingCore");
        Assert.Equal(3, root.Status!.ReadyShards);
        Assert.Equal(6, root.Status.Members!.Count);
        Assert.Equal(0, root.Status.DesiredReaders);
        Assert.Equal(0, root.Status.CurrentReaders);
        Assert.Equal(0, root.Status.ShardsWithReadyReaders);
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

    [Fact]
    public async Task LostPrimaryQuorumSurvivesRepeatedReconcilesWithoutSlotEvidence()
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        var primaries = (await f.Cluster()).Status!.Members!.Where(m => m.ObservedRole == "Primary").Take(2).ToArray();
        foreach (var member in primaries)
        {
            var claim = await f.Client.GetAsync<V1PersistentVolumeClaim>(new("ns", member.PvcName!));
            claim.Status.Phase = "Lost";
            await f.Client.Status().UpdateAsync(claim);
        }
        await f.Client.DeleteAsync(await f.Client.GetAsync<V1Pod>(new("ns", primaries[0].Name)));
        f.Unreachable.UnionWith(Enumerable.Range(0, 6));
        for (int pass = 0; pass < 2; pass++)
        {
            await f.Turn();
            var status = (await f.Cluster()).Status!;
            Assert.Equal("RecoveryRequired", status.Phase);
            foreach (var member in primaries)
                Assert.Equal("Primary", status.Members!.Single(m => m.Name == member.Name).ObservedRole);
            Assert.Null(status.Members!.Single(m => m.Name == primaries[0].Name).RunId);
            Assert.Equal(primaries[1].RunId, status.Members!.Single(m => m.Name == primaries[1].Name).RunId);
        }
    }

    [Fact]
    public async Task ReaderCoverageCountsOnlyVerifiedRetainedReadersOnEachShard()
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        await TopologyFixture.ScaleReaders(f.Client, f.Target, 2);
        await f.Turn();
        await f.ReadyPods();
        var root = await f.Cluster();
        root.Spec.Maintenance.Paused = true;
        root.Spec.ReadersPerShard = 1;
        await f.Client.UpdateAsync(root);

        // Each shard has two live Pods. The retained Reader on shard 1 cannot be verified.
        var readers = (await f.Client.ListAsync<V1Pod>()).Where(p => p.Metadata.Labels[WorkloadLabels.Tier] == "reader");
        var unavailable = readers.Where(p => p.Metadata.Labels[WorkloadLabels.ShardId] == "1")
            .MinBy(p => int.Parse(p.Metadata.Labels[WorkloadLabels.MemberId]))!;
        f.Unreachable.Add(int.Parse(unavailable.Status.PodIP.Split('.')[3]) - 1);
        await f.Turn();
        var status = (await f.Cluster()).Status!;
        Assert.Equal(3, status.DesiredReaders);
        Assert.Equal(6, status.CurrentReaders);
        Assert.Equal(2, status.ReadyReaders);
        Assert.Equal(2, status.ShardsWithReadyReaders);
        Assert.All(status.ReaderCoverage!, shard =>
        {
            Assert.Equal(1, shard.DesiredReaders);
            Assert.Equal(2, shard.CurrentReaders);
            Assert.Equal(shard.ShardId == 1 ? 0 : 1, shard.ReadyReaders);
        });

        await TopologyFixture.ScaleReaders(f.Client, f.Target, 0);
        await f.Turn();
        status = (await f.Cluster()).Status!;
        Assert.Equal(0, status.DesiredReaders);
        Assert.Equal(6, status.CurrentReaders);
        Assert.Equal(0, status.ReadyReaders);
        Assert.Equal(0, status.ShardsWithReadyReaders);
    }

    [Fact]
    public async Task ReaderScaleOutPreservesUnreachableMemberHistoryAndSettlesInMapOrder()
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        var root = await f.Cluster();
        root.Spec!.ReadersPerShard = 1;
        await f.Client.UpdateAsync(root);
        f.Unreachable.Add(1);
        await f.Turn();
        var provisioned = (await f.Cluster()).Status!;
        Assert.Equal("ReaderScale", provisioned.Operation!.Kind);
        var replica = provisioned.Members!.Single(m => m.Name == "db-vkc-s0-1");
        Assert.Equal("Replica", replica.ObservedRole);
        Assert.Equal("run1", replica.RunId);
        f.Unreachable.Clear();
        await f.ReadyPods();
        await f.Turn(); // Publish the verified reader label.
        await f.Turn(); // Switch the selector.
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Client);
        await ReadEndpointSlices.Sync(f.Client, f.Target.Names.Read);
        await f.Turn();
        root = await f.Cluster();
        Assert.Equal("Ready", root.Status!.Phase);
        Assert.Equal(3, root.Status.DesiredReaders);
        Assert.Equal(3, root.Status.CurrentReaders);
        Assert.Equal(3, root.Status.ReadyReaders);
        Assert.Equal(3, root.Status.ShardsWithReadyReaders);
        Assert.Equal([0, 1, 2], root.Status.ReaderCoverage!.Select(s => s.ShardId).Order());
        Assert.All(root.Status.ReaderCoverage!, s =>
        {
            Assert.Equal(1, s.DesiredReaders);
            Assert.Equal(1, s.CurrentReaders);
            Assert.Equal(1, s.ReadyReaders);
        });
        root.Status.ReaderCoverage!.Reverse();
        // Store the map in append order even when FakeClient reorders entries on apply.
        root.Status.Members = root.Status.Members!.OrderBy(m => m.Tier == "Reader").ToList();
        await f.Client.Status().UpdateAsync(root);
        root = await f.Cluster();
        Assert.Equal("Reader", root.Status!.Members!.Last().Tier);
        await f.Turn();
        await f.Turn();
        Assert.Equal(root.Metadata.ResourceVersion, (await f.Cluster()).Metadata.ResourceVersion);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PausedMaintenanceFreezesFilesCredentialsAndEcosystem(bool existing)
    {
        using var f = new TopologyFixture(mapper: new Mapper(true), spec: new()
        {
            Tls = new() { IssuerRef = new() { Name = "issuer" } },
            Metrics = new() { Enabled = true, ServiceMonitor = new() { Enabled = true } }
        });
        if (existing) await f.Start();
        else await f.Turn(); // Finalizer only.
        async Task<string[]> Versions() =>
        [
            .. (await f.Client.ListAsync(EcosystemProjector.Certificate)).Select(x => x.Metadata.ResourceVersion),
            .. (await f.Client.ListAsync(EcosystemProjector.ServiceMonitor)).Select(x => x.Metadata.ResourceVersion),
            .. (await f.Client.ListAsync<V1ConfigMap>()).Select(x => x.Metadata.ResourceVersion),
            .. (await f.Client.ListAsync<V1Secret>()).Select(x => x.Metadata.ResourceVersion)
        ];
        var before = await Versions();
        Assert.Equal(existing ? 4 : 0, before.Length);
        var root = await f.Cluster();
        root.Spec!.Maintenance.Paused = true;
        root.Metadata.Annotations = new Dictionary<string, string> { ["valkey-cube.io/rotate-operator-credentials"] = "next" };
        foreach (bool enable in new[] { false, true })
        {
            root.Spec!.Metrics.ServiceMonitor!.Enabled = enable;
            root.Spec.Tls.IssuerRef = enable ? new() { Name = "next" } : null;
            await f.Client.UpdateAsync(root);
            await f.Turn();
            root = await f.Cluster();
            Assert.Equal("Paused", root.Status!.Phase);
            Assert.Equal(before, await Versions());
        }
        Assert.Empty(f.Wire.Sent);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UnlabelledAclSecretIsForeignEvenWithValidCredentials(bool paused)
    {
        using var f = new TopologyFixture();
        var root = await f.Cluster();
        root.Spec!.Maintenance.Paused = paused;
        root.Metadata.Annotations = new Dictionary<string, string> { ["valkey-cube.io/rotate-operator-credentials"] = "next" };
        await f.Client.UpdateAsync(root);
        var secret = new V1Secret
        {
            Metadata = new() { Name = f.Target.Names.Acl, NamespaceProperty = "ns" },
            Data = InternalCredentialBundle.Generate().ToSecretData()
        };
        await f.Client.CreateAsync(secret);
        await f.Start();
        Assert.Contains((await f.Cluster()).Status!.Conditions!, c => c.Reason == "ForeignAclSecret");
        Assert.Equal(secret.Metadata.ResourceVersion, (await f.Acl()).Metadata.ResourceVersion);
        Assert.Empty(await f.Client.ListAsync<V1ConfigMap>());
    }

    [Fact]
    public async Task RevertingPdbBlockedUpgradeClearsCheckpointAndOperationGauge()
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        var root = await f.Cluster();
        var original = root.Spec!.Pod.Image;
        root.Spec.Pod.Image = "valkey/valkey:9.2.3";
        await f.Client.UpdateAsync(root);

        // FakeClient doesn't enforce PDBs. Seed the checkpoint left by an HTTP 429.
        root = await f.Cluster();
        var blocked = new ValkeyOperationRecordApplyConfiguration
        {
            Id = "upgrade",
            Kind = "RollingUpgrade",
            TargetUid = root.Metadata.Uid,
            Phase = "Blocked",
            Message = "Pod eviction blocked by disruption budget"
        };
        await f.Client.Status().ApplyAsync(ValkeyClusterApplyConfiguration.Create("db", "ns")
            .WithStatus(ValkeyClusterStatusApplyConfiguration.Create().WithOperation(blocked)),
            new ApplyOptions { FieldManager = FieldManagers.OperationExecutor, Force = true });
        root = await f.Cluster();
        var snapshot = new ExecutionSnapshot(root, await new ClusterObserver(f.Client, f).ObserveAsync(root));
        var executor = new TransitionExecutor(new(f.Client, f.Clock), f.Wire);
        Assert.Equal(ExecutionStatus.Blocked, await executor.VerifyAsync(snapshot, new(), CancellationToken.None));

        root.Spec!.Pod.Image = original;
        await f.Client.UpdateAsync(root);
        await f.Turn();
        var status = (await f.Cluster()).Status!;
        Assert.Equal("Ready", status.Phase);
        Assert.Equal("upgrade", status.Operation!.Id);
        Assert.Equal("Succeeded", status.Operation.Phase);
        Assert.Equal("Superseded; desired topology converged", status.Operation.Message);
        Assert.Equal(6, (await f.Client.ListAsync<V1Pod>()).Count);
        Assert.Contains(f.Registry.ScrapePrometheusText().Split('\n'),
            l => l.StartsWith("valkey_cube_operation_in_progress{") && l.Contains("ValkeyCluster") && l.EndsWith(" 0"));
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
        var events = await f.Client.ListAsync<Corev1Event>();
        Assert.Single(events, e => e.Reason == "OperatorCredentialRotationStarted");
        Assert.Single(events, e => e.Reason == "OperatorCredentialRotationCompleted");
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
        }, observationOptions: new() { ClusterDomain = "corp.local" });
        await f.Start();
        Assert.Equal(6, (await f.Client.ListAsync<V1Pod>()).Count);
        if (installed)
        {
            var cert = Assert.Single(await f.Client.ListAsync(EcosystemProjector.Certificate));
            var names = cert.Content["spec"]!["dnsNames"]!.AsArray().Select(n => n!.GetValue<string>()).ToArray();
            Assert.Contains("db-vkc-client.ns.svc.corp.local", names);
            Assert.Contains("*.db-vkc-peers.ns.svc.corp.local", names);
            Assert.DoesNotContain(names, n => n.EndsWith(".cluster.local", StringComparison.Ordinal));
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
        var sample = Assert.Single(next.UtilizationHistory);
        Assert.Equal(600m * 100 / 1024, sample.MemoryPercent);
        Assert.Equal(2, next.Recovery!.ExpectedIncarnation);
        Assert.Equal(now, next.TlsPendingSince);
        var last = tracker.Observe(new(root, Topology.Cluster()), now.AddSeconds(22), null, false, false, null, null);
        Assert.Null(last.TlsPendingSince);
    }
}
