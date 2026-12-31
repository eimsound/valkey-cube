using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Apply;
using KubeMachinery.Schema;
using ValkeyCube.Api.V1alpha1;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

internal sealed class PodClient(IKubeClient client, Exception failure, int denials = 1) : IKubeClient
{
    internal int Creates;
    internal int ClaimReads;
    internal string? TargetUid { get; init; }

    Task IWriter.CreateAsync<T>(T obj, CreateOptions? options, CancellationToken ct)
    {
        Assert.IsType<V1Pod>(obj);
        if (++Creates <= denials) throw failure;
        return client.CreateAsync(obj, options, ct);
    }

    async Task<T> IReader.GetAsync<T>(NamespacedName key, CancellationToken ct)
    {
        if (typeof(T) == typeof(V1PersistentVolumeClaim)) ClaimReads++;
        var value = await client.GetAsync<T>(key, ct);
        if (value is ValkeySentinel target && TargetUid != null)
        {
            var replacement = target.DeepCopy();
            replacement.Metadata.Uid = TargetUid;
            return (T)(object)replacement;
        }
        return value;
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
