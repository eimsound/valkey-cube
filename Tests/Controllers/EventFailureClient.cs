using ControllerRuntime.Client;
using k8s;
using k8s.Models;
using KubeMachinery.Apply;
using KubeMachinery.Schema;

namespace ValkeyCube.Tests.Controllers;

internal sealed class EventFailureClient(IKubeClient client, string reason, bool lostResponse,
    Func<Corev1Event, bool>? fail = null) : IKubeClient
{
    internal List<string> Attempts { get; } = [];

    async Task IWriter.CreateAsync<T>(T obj, CreateOptions? options, CancellationToken ct)
    {
        if (obj is Corev1Event evt && evt.Reason == reason && (fail == null || fail(evt)))
        {
            Attempts.Add(evt.Metadata.Name);
            if (lostResponse && Attempts.Count == 1) await client.CreateAsync(obj, options, ct);
            throw new IOException("Event API unavailable");
        }
        await client.CreateAsync(obj, options, ct);
    }

    Task<T> IReader.GetAsync<T>(NamespacedName key, CancellationToken ct) => client.GetAsync<T>(key, ct);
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
