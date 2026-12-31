using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Apply;
using KubeMachinery.Meta;
using KubeMachinery.Schema;
using ValkeyCube.Controllers;
using ValkeyCube.Execution;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

[Collection("Topology status")]
public sealed class ClusterPodRecreationRetryTests
{
    private sealed class PodClient(IKubeClient client, Exception failure) : IKubeClient
    {
        internal int Creates;
        internal int ClaimReads;

        Task IWriter.CreateAsync<T>(T obj, CreateOptions? options, CancellationToken ct)
        {
            Assert.IsType<V1Pod>(obj);
            if (++Creates == 1) throw failure;
            return client.CreateAsync(obj, options, ct);
        }

        Task<T> IReader.GetAsync<T>(NamespacedName key, CancellationToken ct)
        {
            if (typeof(T) == typeof(V1PersistentVolumeClaim)) ClaimReads++;
            return client.GetAsync<T>(key, ct);
        }

        public Scheme Scheme => client.Scheme;
        public IStatusWriter Status() => client.Status();
        public ISubResourceClient SubResource(string name) => client.SubResource(name);
        Task<UnstructuredObject> IReader.GetAsync(NamespacedName key, UnstructuredObject obj, CancellationToken ct) =>
            client.GetAsync(key, obj, ct);
        Task<IReadOnlyList<T>> IReader.ListAsync<T>(ListOptions? options, CancellationToken ct) => client.ListAsync<T>(options, ct);
        Task<IReadOnlyList<UnstructuredObject>> IReader.ListAsync(GroupVersionKind gvk, ListOptions? options, CancellationToken ct) =>
            client.ListAsync(gvk, options, ct);
        Task IWriter.ApplyAsync(IApplyConfiguration obj, ApplyOptions? options, CancellationToken ct) => client.ApplyAsync(obj, options, ct);
        Task IWriter.UpdateAsync<T>(T obj, UpdateOptions? options, CancellationToken ct) => client.UpdateAsync(obj, options, ct);
        Task IWriter.DeleteAsync<T>(T obj, DeleteOptions? options, CancellationToken ct) => client.DeleteAsync(obj, options, ct);
        Task IWriter.DeleteAllOfAsync<T>(DeleteAllOfOptions? options, CancellationToken ct) => client.DeleteAllOfAsync<T>(options, ct);
        Task IWriter.PatchAsync<T>(T obj, IPatch patch, PatchOptions? options, CancellationToken ct) => client.PatchAsync(obj, patch, options, ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnlyDefinitePodRejectionAllowsRecreationAfterBackoff(bool timeout)
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        var old = (await f.Cluster()).Status!.Members!.First(m => m.ObservedRole == "Replica");
        await f.Client.DeleteAsync(await f.Client.GetAsync<V1Pod>(new("ns", old.Name)));
        var client = new PodClient(f.Client, timeout ? new TimeoutException() : KubeApiException.Forbidden("quota exceeded"));
        var executor = new TransitionExecutor(new(client, f.Clock), f.Wire);
        var controller = new ValkeyClusterReconciler(f.Client, client.Scheme, executor: executor, probe: f, timeProvider: f.Clock);
        var result = await controller.ReconcileAsync(new(TopologyFixture.Key));
        var op = (await f.Cluster()).Status!.Operation!;
        Assert.Equal("ConfigSync", op.Kind);
        Assert.Equal(1, client.Creates);
        Assert.Equal(1, client.ClaimReads);
        Assert.Equal(5, (await f.Client.ListAsync<V1Pod>()).Count);
        if (timeout)
        {
            Assert.Equal("Dispatched", op.Phase);
            f.Clock.Advance(301);
            await controller.ReconcileAsync(new(TopologyFixture.Key));
            var pending = (await f.Cluster()).Status!.Operation!;
            Assert.Equal("Dispatched", pending.Phase);
            Assert.Equal(op.Id, pending.Id);
            Assert.Equal(1, client.Creates);
            return;
        }

        Assert.Equal("Failed", op.Phase);
        Assert.Equal(1, op.Attempt);
        Assert.Contains("Kubernetes rejected Pod creation", op.Message);
        Assert.DoesNotContain("quota exceeded", op.Message);
        Assert.Equal(TimeSpan.FromSeconds(5), result.RequeueAfter);
        f.Clock.Advance(4);
        Assert.Equal(TimeSpan.FromSeconds(1), (await controller.ReconcileAsync(new(TopologyFixture.Key))).RequeueAfter);
        Assert.Equal(1, client.Creates);
        Assert.Equal(1, client.ClaimReads);
        f.Clock.Advance(1);
        await controller.ReconcileAsync(new(TopologyFixture.Key));
        Assert.Equal("Succeeded", (await f.Cluster()).Status!.Operation!.Phase);
        Assert.Equal(2, client.ClaimReads);
        Assert.Equal(2, client.Creates);
        var pod = await f.Client.GetAsync<V1Pod>(new("ns", old.Name));
        Assert.Equal(old.PvcName, pod.Spec.Volumes.Single(v => v.Name == "data").PersistentVolumeClaim.ClaimName);
        Assert.Equal(old.NativeId, pod.Spec.Containers[0].Env.Single(e => e.Name == "EXPECTED_NATIVE_ID").Value);
        Assert.Equal(old.PvcUid, (await f.Client.GetAsync<V1PersistentVolumeClaim>(new("ns", old.PvcName!))).Metadata.Uid);
    }
}
