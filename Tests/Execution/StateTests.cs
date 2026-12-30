using ControllerRuntime.Client;
using KubeMachinery.Meta;
using KubeMachinery.Schema;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using ValkeyCube.Execution;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Execution;

internal sealed class Fixture
{
    internal readonly InMemoryFakeClient Client;
    internal readonly OperationStateMachine State;
    internal static readonly NamespacedName Key = new("ns", "db");
    internal readonly InternalCredentialBundle Credentials = InternalCredentialBundle.Generate();

    internal Fixture(ValkeyClusterSpec? cluster = null, ValkeySentinelSpec? sentinel = null)
    {
        var scheme = Scheme.CreateDefault();
        GroupVersionInfo.AddToScheme(scheme);
        var builder = new FakeClientBuilder().WithScheme(scheme);
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (!Directory.Exists(Path.Combine(dir.FullName, "config/crd/bases"))) dir = dir.Parent!;
        foreach (var file in Directory.GetFiles(Path.Combine(dir.FullName, "config/crd/bases"), "*.yaml"))
            builder.WithCrdYaml(File.ReadAllText(file));
        Client = builder.WithObjects(
            new ValkeyCluster { Metadata = new() { Name = "db", NamespaceProperty = "ns", Uid = "cluster" }, Spec = cluster ?? new() },
            new ValkeySentinel { Metadata = new() { Name = "db", NamespaceProperty = "ns", Uid = "sentinel" }, Spec = sentinel ?? new() }).Build();
        State = new(Client);
    }

    internal Task PatchClusterStatusAsync() =>
        Client.Status().ApplyAsync(ValkeyClusterApplyConfiguration.Create("db", "ns")
            .WithStatus(ValkeyClusterStatusApplyConfiguration.Create().WithPhase("Updating")),
            new ApplyOptions { FieldManager = FieldManagers.ClusterController, Force = true }, CancellationToken.None);

    internal async Task<ExecutionSnapshot> Snapshot(bool cluster = true) => cluster
        ? new(await Client.GetAsync<ValkeyCluster>(Key), Cluster())
        : new(await Client.GetAsync<ValkeySentinel>(Key), Sentinel());
}

public sealed class StateTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ResourceVersionAndManagerIsolation(bool cluster)
    {
        var f = new Fixture();
        var ct = CancellationToken.None;
        Task Set(string phase)
        {
            var options = new ApplyOptions { FieldManager = cluster ? FieldManagers.ClusterController : FieldManagers.SentinelController, Force = true };
            var condition = new KubeMachinery.Apply.ConditionApplyConfiguration { Type = "Ready", Status = "True", Reason = "Healthy", Message = "OK" };
            return cluster ? f.Client.Status().ApplyAsync(ValkeyClusterApplyConfiguration.Create("db", "ns")
                .WithStatus(ValkeyClusterStatusApplyConfiguration.Create().WithPhase(phase).WithConditions(condition)), options, ct)
                : f.Client.Status().ApplyAsync(ValkeySentinelApplyConfiguration.Create("db", "ns")
                .WithStatus(ValkeySentinelStatusApplyConfiguration.Create().WithPhase(phase).WithConditions(condition)), options, ct);
        }

        await Set("Ready");
        var cursor = new OperationStateMachine.Cursor(f.State, await f.Snapshot(cluster));
        var stale = new OperationStateMachine.Cursor(f.State, await f.Snapshot(cluster));
        var op = cursor.Start("ConfigSync");
        await cursor.SaveAsync(op, ct);
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => stale.SaveAsync(stale.Start("Recovery"), ct));
        Assert.True(KubeErrorHelper.IsConflict(ex), ex.ToString());
        await Set("Updating");
        var live = await f.Snapshot(cluster);
        Assert.Equal(op.Id, live.Operation?.Id);
        cursor = new(f.State, live);
        op.Phase = "Verifying";
        await cursor.SaveAsync(op, ct);
        Assert.Equal("Verifying", (await f.Snapshot(cluster)).Operation?.Phase);
        await cursor.SaveAsync(null, ct);
        Assert.Null((await f.Snapshot(cluster)).Operation);
        var c = (await f.Client.GetAsync<ValkeyCluster>(Fixture.Key)).Status;
        var s = (await f.Client.GetAsync<ValkeySentinel>(Fixture.Key)).Status;
        Assert.Equal("Updating", cluster ? c?.Phase : s?.Phase);
        Assert.Equal("Healthy", Assert.Single((cluster ? c?.Conditions : s?.Conditions)!).Reason);
    }
}
