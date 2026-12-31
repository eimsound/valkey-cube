using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Tests.Controllers;
using ValkeyCube.Tests.Observation;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Integration;

[Collection("Peripheral controllers")]
public sealed class SentinelRecoveryTests
{
    private sealed class Probe(TopologyFixture fixture) : IValkeyNodeProbe
    {
        internal ReplicationInfo? Returning;
        internal string Databases = "16";

        public async Task<Observation<NodeReadings>> ProbeAsync(ProbeRequest request, CancellationToken ct = default)
        {
            var reading = await fixture.ProbeAsync(request, ct);
            if (request.Kind != ProbeKind.SentinelData || reading is not Observation<NodeReadings>.Known known)
                return reading;
            var node = known.Value with
            {
                Config = new Dictionary<string, string>(known.Value.Config) { ["appendonly"] = "no", ["databases"] = Databases }
            };
            if (Returning != null && request.Endpoint.Host == ObservationFixture.Ip(0))
                node = node with
                {
                    Role = new RoleInfo.Primary(Returning.PrimaryOffset, []),
                    Replication = Returning,
                    KeyspaceEmpty = true
                };
            else if (Returning != null && node.Role is RoleInfo.Primary)
                node = node with
                {
                    Replication = node.Replication! with
                    {
                        ReplicationId = new string('b', 40),
                        SecondaryReplicationId = new string('a', 40),
                        SecondReplicationOffset = 101
                    }
                };
            return new Observation<NodeReadings>.Known(node);
        }
    }

    private static async Task Restore(PeripheralFixture f, Probe probe)
    {
        var root = await f.F.Sentinel();
        root.Spec!.Bootstrap = new() { RestoreName = "cold" };
        root.Spec.Persistence.AppendOnly = false;
        root.Spec.Config = new() { ["databases"] = "16" };
        root.Spec.Placement.Failback.Enabled = false;
        await f.Client.UpdateAsync(root);
        await f.F.Start();
        async Task<ExecutionSnapshot> Observe()
        {
            var current = await f.F.Sentinel();
            return new(current, await new SentinelObserver(f.Client, probe).ObserveAsync(current));
        }
        var input = new ColdRestoreInput("cold", new(ValkeyToolContract.ContractVersion, "backup", "source",
            f.Clock.GetUtcNow(), ValkeyToolContract.SentinelTopology, 1,
            [new("0", "0.rdb", 100, PeripheralFixture.Digest, new string('a', 40), 100, [])]),
            new() { Bucket = "bucket" }, "prefix", PeripheralFixture.Digest, "restored");
        Assert.Equal(ExecutionStatus.Succeeded, await f.Coordinator.AcquireRestoreBarrierAsync(await Observe(), "restored", default));
        var credentials = InternalCredentialBundle.FromSecret(await f.F.Acl());
        async Task<ExecutionStatus> Apply() =>
            await f.Coordinator.VerifyColdRestoreDiffAndCompleteAsync(await Observe(), input, credentials, [], default);
        Assert.Equal(ExecutionStatus.AwaitingObservation, await Apply());
        Assert.Contains((await f.Read<V1Pod>("db-vks-data-0")).Spec.InitContainers, c => c.Name == "restore");
        await f.F.ReadyPods();
        Assert.Equal(ExecutionStatus.AwaitingObservation, await Apply());
        await f.F.ReadyPods();
        Assert.Equal(ExecutionStatus.Succeeded, await Apply());
        Assert.Equal("restored", (await f.F.Sentinel()).Status!.CompletedRestoreUid);
    }

    private static async Task Roll(PeripheralFixture f, ValkeySentinelReconciler controller, Probe probe, string databases)
    {
        var fixture = f.F;
        var wire = fixture.Wire;
        var before = await fixture.Sentinel();
        before.Spec!.Config!["databases"] = probe.Databases = databases;
        await f.Client.UpdateAsync(before);
        for (int i = 0; i < 15; i++)
        {
            int sent = wire.Sent.Count;
            await ReadEndpointSlices.Sync(f.Client, fixture.Target.Names.Client);
            await ReadEndpointSlices.Sync(f.Client, fixture.Target.Names.Read);
            await f.Run(controller, "db");
            if (wire.Sent.Skip(sent).Contains("coordinated mymaster")) fixture.Failover = !fixture.Failover;
            if ((await fixture.Sentinel()).Status!.Phase == "Ready") break;
            await fixture.ReadyPods();
        }
        var after = (await fixture.Sentinel()).Status!;
        Assert.Equal("Ready", after.Phase);
        Assert.NotEqual(before.Status!.CurrentPrimary, after.CurrentPrimary);
        foreach (var old in before.Status.Members!.Where(m => m.Tier == "Core"))
        {
            var current = after.Members!.Single(m => m.Name == old.Name);
            Assert.NotEqual(old.PodUid, current.PodUid);
            Assert.Equal(old.PvcUid, current.PvcUid);
        }
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task PausedFailoverAfterRestoreAndTwoRollsRequiresProofOrExplicitReplacement(bool prefix, bool delete)
    {
        using var f = new PeripheralFixture(cluster: false);
        var fixture = f.F;
        var wire = fixture.Wire;
        var probe = new Probe(fixture);
        ValkeySentinelReconciler Restart() => new(f.Client, ((IKubeClient)f.Client).Scheme,
            probe: probe, transport: wire, eventRecorder: fixture.Events, timeProvider: f.Clock);
        await Restore(f, probe);
        var controller = Restart();
        await f.Run(controller, "db");
        await ReadEndpointSlices.Sync(f.Client, fixture.Target.Names.Client);
        await ReadEndpointSlices.Sync(f.Client, fixture.Target.Names.Read);
        await f.Run(controller, "db");
        Assert.Equal("Ready", (await fixture.Sentinel()).Status!.Phase);
        await Roll(f, controller, probe, "8");
        await Roll(f, controller, probe, "16");

        var root = await fixture.Sentinel();
        var former = root.Status!.Members!.Single(m => m.Name == root.Status.CurrentPrimary);
        Assert.Equal("db-vks-data-0", former.Name);
        var sentBeforePause = wire.Sent.Count;
        root.Spec!.Maintenance.Paused = true;
        if (delete) root.Spec.Storage.RetentionPolicy.WhenReplaced = ValkeyRetentionPolicies.Delete;
        await f.Client.UpdateAsync(root);
        await f.Client.DeleteAsync(await f.Read<V1Pod>(former.Name));
        fixture.Failover = true;
        await f.Run(controller, "db");
        root = await fixture.Sentinel();
        Assert.Equal("Paused", root.Status!.Phase);
        Assert.Equal("db-vks-data-1", root.Status.CurrentPrimary);
        Assert.DoesNotContain(await f.Client.ListAsync<V1Pod>(), p => p.Metadata.Name == former.Name);
        root.Spec!.Maintenance.Paused = false;
        await f.Client.UpdateAsync(root);
        await f.Run(controller, "db");
        var recreated = await f.Read<V1Pod>(former.Name);
        Assert.NotEqual(former.PodUid, recreated.Metadata.Uid);
        Assert.Null(recreated.Spec.InitContainers);
        Assert.Equal(former.PvcName, recreated.Spec.Volumes.Single(v => v.Name == "data").PersistentVolumeClaim.ClaimName);
        Assert.Equal(former.PvcUid, (await f.Read<V1PersistentVolumeClaim>(former.PvcName!)).Metadata.Uid);

        fixture.RunIds[0] = "restarted";
        probe.Returning = new("master", new string('c', 40), 100, null, null, 0, null, null, null, null, [])
        {
            SecondaryReplicationId = new string(prefix ? 'a' : 'd', 40),
            SecondReplicationOffset = 101
        };
        wire.Role = new RoleInfo.Primary(100, []);
        await fixture.ReadyPods();
        controller = Restart();
        await f.Run(controller, "db");
        if (!prefix)
        {
            Assert.Equal("RecoveryRequired", (await fixture.Sentinel()).Status!.Phase);
            f.Clock.Advance(224);
            await f.Run(Restart(), "db");
            root = await fixture.Sentinel();
            Assert.Equal("RecoveryRequired", root.Status!.Phase);
            var condition = Assert.Single(root.Status.Conditions!, c => c.Type == "RecoveryRequired" && c.Status == "True");
            const string key = "valkey-cube.io/replace-member-volume";
            var value = $"{former.Name}:{former.Incarnation}:{former.PvcUid}";
            Assert.Contains($"{key}={value}", condition.Message);
            Assert.Contains(root.Status.CurrentPrimary!, condition.Message);
            Assert.Single(fixture.Events.Events, e => e.Reason == "RecoveryRequired" && e.Message == condition.Message);
            Assert.DoesNotContain(await f.Client.ListAsync<V1Pod>(), p => p.Metadata.Labels.TryGetValue(WorkloadLabels.Serving, out var serving) && serving == "true");
            Assert.Equal(sentBeforePause, wire.Sent.Count);
            root.Metadata.Annotations = new Dictionary<string, string> { [key] = value + "-stale" };
            await f.Client.UpdateAsync(root);
            await f.Run(controller, "db");
            root = await fixture.Sentinel();
            Assert.Equal("RecoveryRequired", root.Status!.Phase);
            Assert.Equal(recreated.Metadata.Uid, (await f.Read<V1Pod>(former.Name)).Metadata.Uid);
            Assert.Equal(sentBeforePause, wire.Sent.Count);

            root.Metadata.Annotations[key] = value;
            await f.Client.UpdateAsync(root);
            await f.Run(controller, "db");
            var eviction = (await fixture.Sentinel()).Status!.Operation!;
            Assert.Equal("Recovery", eviction.Kind);
            Assert.Equal(former.Name, eviction.SourceMember);
            Assert.Equal("Verifying", eviction.Phase);
            Assert.DoesNotContain(await f.Client.ListAsync<V1Pod>(), p => p.Metadata.Name == former.Name);
            controller = Restart();
            await f.Run(controller, "db");
            var replacement = await f.Read<V1Pod>(former.Name);
            var claim = replacement.Spec.Volumes.Single(v => v.Name == "data").PersistentVolumeClaim.ClaimName;
            Assert.Equal(WorkloadNaming.Pvc(former.Name, former.Incarnation!.Value + 1), claim);
            Assert.NotEqual(former.PvcUid, (await f.Read<V1PersistentVolumeClaim>(claim)).Metadata.Uid);
            Assert.Equal(!delete, (await f.Client.ListAsync<V1PersistentVolumeClaim>()).Any(p => p.Metadata.Uid == former.PvcUid));
            probe.Returning = probe.Returning with { PrimaryOffset = 0, SecondaryReplicationId = null, SecondReplicationOffset = null };
            wire.Role = new RoleInfo.Primary(0, []);
            await fixture.ReadyPods();
            await f.Run(controller, "db");
        }
        Assert.Equal(["replicaof 10.0.0.2", "rewrite"], wire.Sent.Skip(sentBeforePause));
        probe.Returning = null;
        await f.Run(controller, "db");
        await ReadEndpointSlices.Sync(f.Client, fixture.Target.Names.Client);
        await ReadEndpointSlices.Sync(f.Client, fixture.Target.Names.Read);
        await f.Run(controller, "db");
        var status = (await fixture.Sentinel()).Status!;
        Assert.Equal("Ready", status.Phase);
        Assert.Equal("restored", status.CompletedRestoreUid);
        Assert.Equal("Replica", status.Members!.Single(m => m.Name == former.Name).ObservedRole);
        Assert.DoesNotContain(status.Conditions!, c => c.Type == "RecoveryRequired" && c.Status == "True");
        Assert.Equal(sentBeforePause + 2, wire.Sent.Count);
    }
}
