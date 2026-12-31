using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Apply;
using KubeMachinery.Meta;
using KubeMachinery.Schema;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Execution;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

[Collection("Topology status")]
public sealed class ClusterPodRecreationRetryTests
{
    private sealed class PodClient(IKubeClient client, Exception failure, int denials = 1) : IKubeClient
    {
        internal int Creates;
        internal int ClaimReads;

        Task IWriter.CreateAsync<T>(T obj, CreateOptions? options, CancellationToken ct)
        {
            Assert.IsType<V1Pod>(obj);
            if (++Creates <= denials) throw failure;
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

    [Fact]
    public async Task UserTogglesDuringQuotaDenialPreservePodRetryAcrossReconcilerRestarts()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await ValkeyUserReconcilerTests.BindUsers(f);
        await f.Run(f.User, "alice");
        var old = (await f.F.Cluster()).Status!.Members!.First(m => m.ObservedRole == "Replica");
        await f.Client.DeleteAsync(await f.Read<V1Pod>(old.Name));

        var client = new PodClient(f.Client, KubeApiException.Forbidden("quota exceeded"), denials: 2);
        ValkeyClusterReconciler Restart() => new(f.Client, client.Scheme, probe: f.F, timeProvider: f.Clock,
            executor: new(new(client, f.Clock), f.F.Wire));
        var load = f.F.Wire.OnSend!;
        ValkeyOperationRecord? acquired = null;
        f.F.Wire.OnSend = async command =>
        {
            var status = (await f.F.Cluster()).Status!;
            var active = status.Operation!;
            acquired = Assert.Single(status.TopologyRetries!);
            Assert.Equal("AclSync", active.Kind);
            Assert.Equal("Dispatched", active.Phase);
            Assert.NotNull(active.RequestUid);
            await load(command);
        };

        foreach (var attempt in new[] { 1, 2 })
        {
            var delay = TimeSpan.FromSeconds(attempt == 1 ? 5 : 10);
            Assert.Equal(delay, (await f.Run(Restart(), "db")).RequeueAfter);
            var failed = (await f.F.Cluster()).Status!.Operation!;
            Assert.Equal("ConfigSync", failed.Kind);
            Assert.Equal("Failed", failed.Phase);
            Assert.Equal(attempt, failed.Attempt);

            f.Clock.Advance(1);
            var alice = await f.Read<ValkeyUser>("alice");
            alice.Spec!.Enabled = !alice.Spec.Enabled;
            await f.Client.UpdateAsync(alice);
            acquired = null;
            await f.Run(f.User, "alice");
            Assert.Equal(failed.Id, acquired?.Id);
            Assert.Equal(failed.UpdatedAt, acquired!.UpdatedAt);
            Assert.Equal(5, f.F.Wire.Sent.Count(c => c == "kill alice"));
            Assert.Equal(old.Name, Assert.Single((await f.Read<ValkeyUser>("alice")).Status!.FailedMembers!));
            var root = await f.F.Cluster();
            Assert.Equal("AclSync", root.Status!.Operation!.Kind);
            Assert.Equal("Failed", root.Status.Operation.Phase);
            Assert.Equal(failed.Id, Assert.Single(root.Status.TopologyRetries!).Id);
            var files = await f.F.Acl();
            Assert.Equal(delay - TimeSpan.FromSeconds(1), (await f.Run(Restart(), "db", 3)).RequeueAfter);
            Assert.Equal(attempt, client.Creates);
            Assert.Equal(attempt, client.ClaimReads);
            Assert.Equal(root.Metadata.ResourceVersion, (await f.F.Cluster()).Metadata.ResourceVersion);
            Assert.Equal(files.Metadata.ResourceVersion, (await f.F.Acl()).Metadata.ResourceVersion);
            f.Clock.Advance((int)delay.TotalSeconds - 1);
        }

        f.F.Wire.OnSend = load;
        await f.Run(Restart(), "db");
        Assert.Null((await f.F.Cluster()).Status!.TopologyRetries);
        Assert.Equal(3, client.Creates);
        Assert.Equal(3, client.ClaimReads);
        var pod = await f.Read<V1Pod>(old.Name);
        Assert.Equal(old.NativeId, pod.Spec.Containers[0].Env.Single(e => e.Name == "EXPECTED_NATIVE_ID").Value);
        Assert.Equal(old.PvcUid, (await f.Read<V1PersistentVolumeClaim>(old.PvcName!)).Metadata.Uid);
        await f.F.ReadyPods();
        await f.Run(Restart(), "db", 2);
        await f.Run(f.User, "alice");
        Assert.Equal("Ready", (await f.F.Cluster()).Status!.Phase);
        Assert.Equal(6, (await f.Read<ValkeyUser>("alice")).Status!.AppliedMembers);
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
