using ControllerRuntime.Client;
using ControllerRuntime.Reconcile;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

// The registry scrapes every active ValkeyCube meter, and other fixtures also publish ns/db.
[Collection("Topology status")]
public sealed class ValkeyClusterFinalizerTests
{
    [Fact]
    public async Task ImmediateDeletionAfterSwitchToRetainDetachesExistingClaims()
    {
        using var f = new TopologyFixture();
        await f.Start();
        var root = await f.Cluster();
        root.Spec!.Storage.RetentionPolicy.WhenDeleted = "Delete";
        await f.Client.UpdateAsync(root);
        foreach (var claim in await f.Client.ListAsync<V1PersistentVolumeClaim>())
        {
            claim.Metadata.OwnerReferences = [new()
            {
                ApiVersion = root.ApiVersion, Kind = root.Kind, Name = root.Metadata.Name,
                Uid = root.Metadata.Uid, Controller = false, BlockOwnerDeletion = false
            }];
            await f.Client.UpdateAsync(claim);
        }
        root = await f.Cluster();
        root.Spec!.Storage.RetentionPolicy.WhenDeleted = "Retain";
        await f.Client.UpdateAsync(root);
        await f.Client.DeleteAsync(root);
        await f.Turn();
        await f.Turn();
        Assert.Empty(await f.Client.ListAsync<ValkeyCluster>());
        var claims = await f.Client.ListAsync<V1PersistentVolumeClaim>();
        Assert.Equal(6, claims.Count);
        Assert.All(claims, claim => Assert.Empty(claim.Metadata.OwnerReferences ?? []));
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
}
