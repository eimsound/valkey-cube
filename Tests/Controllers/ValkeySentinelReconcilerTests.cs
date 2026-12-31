using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using k8s.Models;
using ControllerRuntime.Reconcile;
using ValkeyCube.Observation;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

public sealed class ValkeySentinelReconcilerTests
{
    [Fact]
    public async Task SentinelBootstrapsDataBeforeVoters()
    {
        using var f = new TopologyFixture(false);
        Assert.Equal(ReconcileResult.Empty, await f.Controller.ReconcileAsync(new("ns", "gone")));
        await f.Bootstrap();
        var root = await f.Sentinel();
        Assert.Contains(root.Status!.Conditions!, c => c.Type == "ReadServiceAvailable" && c.Status == "True" &&
            c.Reason == "ServingCore");
        Assert.Equal("db-vks-data-0", root.Status!.CurrentPrimary);
        Assert.Equal(3, root.Status.ReadyDataNodes);
        Assert.Equal(3, root.Status.ReadySentinels);
        Assert.Equal(2, f.Wire.Sent.Count(s => s.StartsWith("replicaof ")));
        Assert.Equal(WorkloadLabels.FormatReaderSelector("ValkeySentinel", "db"), root.Status.ReaderSelector);
        var scale = await f.Client.SubResource("scale").GetAsync<ValkeySentinel, V1Scale>(root);
        Assert.Equal(0, scale.Spec.Replicas);
        Assert.Equal(0, scale.Status.Replicas);
        Assert.Equal(root.Status.ReaderSelector, scale.Status.Selector);
        await f.Turn();
        Assert.Equal(root.Metadata.ResourceVersion, (await f.Sentinel()).Metadata.ResourceVersion);
    }

    [Fact]
    public async Task ReturningEmptyFormerPrimaryIsStillCompetingAfterQuorumLoss()
    {
        using var f = new TopologyFixture(false);
        await f.Bootstrap();
        var sent = f.Wire.Sent.Count;
        f.Unreachable.UnionWith([0, 3, 4]);
        await f.Turn();
        var status = (await f.Sentinel()).Status!;
        Assert.Equal("db-vks-data-0", status.CurrentPrimary);
        var former = status.Members!.Single(m => m.Name == status.CurrentPrimary);
        Assert.Equal("Primary", former.ObservedRole);
        Assert.Equal("run0", former.RunId);

        f.Failover = true;
        f.Unreachable.ExceptWith([3, 4]);
        await f.Turn();
        status = (await f.Sentinel()).Status!;
        Assert.Equal("db-vks-data-1", status.CurrentPrimary);
        Assert.Equal("Primary", status.Members!.Single(m => m.Name == former.Name).ObservedRole);

        f.Unreachable.Clear();
        f.EmptyFormerPrimary = true;
        var observed = await new SentinelObserver(f.Client, f).ObserveAsync(await f.Sentinel());
        Assert.Contains("Competing data primaries", observed.Reasons);
        await f.Turn();
        status = (await f.Sentinel()).Status!;
        Assert.Equal("Degraded", status.Phase);
        Assert.Equal("db-vks-data-1", status.CurrentPrimary);
        Assert.Equal(sent, f.Wire.Sent.Count);
    }

    [Fact]
    public async Task PauseThenRestoreGateBlocksDataPlaneWork()
    {
        using var f = new TopologyFixture(false);
        var root = await f.Sentinel();
        root.Spec!.Maintenance.Paused = true;
        root.Spec.Bootstrap = new() { RestoreName = "cold" };
        await f.Client.UpdateAsync(root);
        await f.Start();
        root = await f.Sentinel();
        Assert.Equal("Paused", root.Status!.Phase);
        Assert.Contains(root.Status.Conditions!, c => c.Type == "Progressing" && c.Status == "False");
        Assert.Empty(await f.Client.ListAsync<V1Secret>());
        Assert.Empty(await f.Client.ListAsync<V1ConfigMap>());
        root.Spec!.Maintenance.Paused = false;
        await f.Client.UpdateAsync(root);
        await f.Turn();
        root = await f.Sentinel();
        Assert.NotNull(InternalCredentialBundle.FromSecret(await f.Acl()));
        Assert.Equal("Bootstrapping", root.Status!.Phase);
        Assert.Contains(root.Status.Conditions!, c => c.Reason == "AwaitingBootstrapRestore");
        Assert.Empty(await f.Client.ListAsync<V1Pod>());
        Assert.Empty(f.Wire.Sent);
    }

    [Fact]
    public async Task ForeignAclRemainsUntouched()
    {
        using var f = new TopologyFixture(false);
        var foreign = new V1Secret
        {
            Metadata = new()
            {
                Name = f.Target.Names.Acl,
                NamespaceProperty = "ns",
                Labels = new Dictionary<string, string> { [WorkloadLabels.TargetUid] = "other" }
            }
        };
        await f.Client.CreateAsync(foreign);
        await f.Start();
        Assert.Equal("Degraded", (await f.Sentinel()).Status!.Phase);
        Assert.Equal(foreign.Metadata.ResourceVersion, (await f.Acl()).Metadata.ResourceVersion);
        Assert.Contains(f.Events.Events, e => e.Reason == "ForeignAclSecret");
    }

    [Fact]
    public async Task SentinelRetentionIsTierSpecific()
    {
        using var f = new TopologyFixture(false);
        var root = await f.Sentinel();
        root.Spec!.SentinelStorage = new() { RetentionPolicy = new() { WhenDeleted = "Delete" } };
        await f.Client.UpdateAsync(root);
        await f.Bootstrap();
        await f.Client.DeleteAsync(await f.Sentinel());
        Assert.False((await f.Turn()).IsZero);
        Assert.Equal(6, (await f.Client.ListAsync<V1PersistentVolumeClaim>()).Count);
        Assert.True((await f.Turn()).IsZero);
        var retained = await f.Client.ListAsync<V1PersistentVolumeClaim>();
        Assert.Equal(3, retained.Count);
        Assert.All(retained, p => Assert.Equal("core", p.Metadata.Labels[WorkloadLabels.Tier]));
    }

    [Fact]
    public async Task ExpiredAclBarrierIsVerifiedWithoutPruningRestoreMarker()
    {
        using var f = new TopologyFixture(false);
        await f.Bootstrap();
        var root = await f.Sentinel();
        var checkpoint = new ValkeyOperationRecordApplyConfiguration
        {
            Kind = "AclSync",
            TargetUid = root.Metadata.Uid,
            Phase = "Dispatched",
            RequestUid = "user",
            DeadlineAt = f.Clock.GetUtcNow().UtcDateTime.AddSeconds(10)
        };
        await f.Client.Status().ApplyAsync(ValkeySentinelApplyConfiguration.Create("db", "ns")
            .WithUid(root.Metadata.Uid).WithStatus(ValkeySentinelStatusApplyConfiguration.Create()
                .WithCompletedRestoreUid("restore").WithOperation(checkpoint)),
            new ApplyOptions { FieldManager = FieldManagers.OperationExecutor, Force = true });
        await f.Turn();
        Assert.Equal("Dispatched", (await f.Sentinel()).Status!.Operation!.Phase);
        f.Clock.Advance(11);
        await f.Turn();
        var status = (await f.Sentinel()).Status!;
        Assert.Equal("Failed", status.Operation!.Phase);
        Assert.Equal("restore", status.CompletedRestoreUid);
        Assert.Equal("Ready", status.Phase);
    }

    [Fact]
    public async Task BootstrapResolvesOnlyMatchingUsersAndNeverStoresPlaintext()
    {
        using var f = new TopologyFixture(false);
        var user = new ValkeyUser
        {
            Metadata = new() { Name = "app", NamespaceProperty = "ns" },
            Spec = new()
            {
                TargetRef = new() { Name = "db", Kind = "ValkeySentinel" },
                Username = "reader",
                PasswordSecretRef = new() { Name = "login", Key = "key" },
                AclRules = ["~app:*", "+get"]
            }
        };
        await f.Client.CreateAsync(user);
        await f.Client.CreateAsync(new V1Secret
        {
            Metadata = new() { Name = "login", NamespaceProperty = "ns" },
            Data = new Dictionary<string, byte[]> { ["key"] = "strong-password"u8.ToArray() }
        });
        await f.Start();
        var secret = await f.Acl();
        var acl = System.Text.Encoding.UTF8.GetString(secret.Data["users.acl"]);
        Assert.Contains("user reader on #", acl);
        Assert.DoesNotContain("strong-password", acl);
        Assert.DoesNotContain("reader", System.Text.Encoding.UTF8.GetString(secret.Data["sentinel-users.acl"]));
    }
}
