using System.Text;
using ControllerRuntime.Client;
using ValkeyCube.Controllers;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class OperatorRetirementTests
{
    [Fact]
    public async Task StaleOverlapSurvivesRestartAndBlocksNextRotationUntilConfirmed()
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        const string request = "valkey-cube.io/rotate-operator-credentials";
        const string completed = "OperatorCredentialRotationCompleted";
        var root = await f.Cluster();
        root.Metadata.Annotations = new Dictionary<string, string> { [request] = "first" };
        await f.Client.UpdateAsync(root);
        await f.Turn();
        var overlap = await f.Acl();
        var credentials = InternalCredentialBundle.FromSecret(overlap);
        Assert.NotNull(credentials.OperatorSecondaryPassword);
        f.StaleAcls[1] = Encoding.UTF8.GetString(overlap.Data["users.acl"]);
        await f.Turn();
        var retiring = await f.Acl();
        Assert.Null(InternalCredentialBundle.FromSecret(retiring).OperatorSecondaryPassword);
        Assert.Contains(f.Events.Events, e => e.Reason == "OperatorCredentialRetirementPending");
        Assert.DoesNotContain(f.Events.Events, e => e.Reason == completed);
        Assert.All(retiring.Metadata.Annotations.Values, v =>
        {
            Assert.DoesNotContain(credentials.OperatorSecondaryPassword, v);
            Assert.DoesNotContain(credentials.OperatorPrimaryPassword, v);
        });
        await f.Turn();
        Assert.DoesNotContain(f.Events.Events, e => e.Reason == completed);
        root = await f.Cluster();
        root.Metadata.Annotations[request] = "second";
        await f.Client.UpdateAsync(root);
        var restarted = new ValkeyClusterReconciler(f.Client, ((IKubeClient)f.Client).Scheme, probe: f,
            timeProvider: f.Clock, transport: f.Wire, eventRecorder: f.Events);
        await restarted.ReconcileAsync(new(TopologyFixture.Key));
        Assert.Equal("first", (await f.Acl()).Metadata.Annotations["valkey-cube.io/operator-rotation-token"]);
        Assert.DoesNotContain(f.Events.Events, e => e.Reason == completed);
        f.StaleAcls.Clear();
        await restarted.ReconcileAsync(new(TopologyFixture.Key));
        Assert.Single(f.Events.Events, e => e.Reason == completed);
        await restarted.ReconcileAsync(new(TopologyFixture.Key));
        Assert.Equal("second", (await f.Acl()).Metadata.Annotations["valkey-cube.io/operator-rotation-token"]);
        Assert.Single(f.Events.Events, e => e.Reason == completed);
    }
}
