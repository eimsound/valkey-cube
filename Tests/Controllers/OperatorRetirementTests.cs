using System.Text;
using ControllerRuntime.Client;
using ControllerRuntime.Reconcile;
using ControllerRuntime.Recorder;
using k8s;
using k8s.Models;
using KubeMachinery.Apply;
using KubeMachinery.Schema;
using ValkeyCube.Controllers;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class OperatorRetirementTests
{
    private const string Request = "valkey-cube.io/rotate-operator-credentials";
    private const string Started = "OperatorCredentialRotationStarted";
    private const string Pending = "OperatorCredentialRetirementPending";
    private const string Completed = "OperatorCredentialRotationCompleted";

    [Fact]
    public async Task StaleOverlapSurvivesRestartAndBlocksNextRotationUntilConfirmed()
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        var root = await f.Cluster();
        root.Metadata.Annotations = new Dictionary<string, string> { [Request] = "first" };
        await f.Client.UpdateAsync(root);
        await f.Turn();
        var overlap = await f.Acl();
        var credentials = InternalCredentialBundle.FromSecret(overlap);
        Assert.NotNull(credentials.OperatorSecondaryPassword);
        f.StaleAcls[1] = Encoding.UTF8.GetString(overlap.Data["users.acl"]);
        await f.Turn();
        var retiring = await f.Acl();
        Assert.Null(InternalCredentialBundle.FromSecret(retiring).OperatorSecondaryPassword);
        var events = await f.Client.ListAsync<Corev1Event>();
        Assert.Single(events, e => e.Reason == Pending);
        Assert.DoesNotContain(events, e => e.Reason == Completed);
        Assert.All(retiring.Metadata.Annotations.Values, v =>
        {
            Assert.DoesNotContain(credentials.OperatorSecondaryPassword, v);
            Assert.DoesNotContain(credentials.OperatorPrimaryPassword, v);
        });
        await f.Turn();
        Assert.DoesNotContain(await f.Client.ListAsync<Corev1Event>(), e => e.Reason == Completed);
        root = await f.Cluster();
        root.Metadata.Annotations[Request] = "second";
        await f.Client.UpdateAsync(root);
        var restarted = new ValkeyClusterReconciler(f.Client, ((IKubeClient)f.Client).Scheme, probe: f,
            timeProvider: f.Clock, transport: f.Wire, eventRecorder: f.Events);
        await restarted.ReconcileAsync(new(TopologyFixture.Key));
        Assert.Equal("first", (await f.Acl()).Metadata.Annotations["valkey-cube.io/operator-rotation-token"]);
        Assert.DoesNotContain(await f.Client.ListAsync<Corev1Event>(), e => e.Reason == Completed);
        f.StaleAcls.Clear();
        await restarted.ReconcileAsync(new(TopologyFixture.Key));
        Assert.Single(await f.Client.ListAsync<Corev1Event>(), e => e.Reason == Completed);
        await restarted.ReconcileAsync(new(TopologyFixture.Key));
        Assert.Equal("second", (await f.Acl()).Metadata.Annotations["valkey-cube.io/operator-rotation-token"]);
        Assert.Single(await f.Client.ListAsync<Corev1Event>(), e => e.Reason == Completed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RepeatedCyclesHaveIndependentEventsEvenWhenRecorderIsThrottled(bool cluster)
    {
        using var f = new TopologyFixture(cluster);
        await f.Bootstrap();
        IKubeClient client = f.Client;
        using var recorder = new KubeEventRecorder(client, "controller", new EventRecorderOptions { Burst = 1 });
        IReconciler controller = cluster
            ? new ValkeyClusterReconciler(client, client.Scheme, probe: f, timeProvider: f.Clock, transport: f.Wire, eventRecorder: recorder)
            : new ValkeySentinelReconciler(client, client.Scheme, probe: f, timeProvider: f.Clock, transport: f.Wire, eventRecorder: recorder);
        IKubernetesObject<V1ObjectMeta> root = cluster ? await f.Cluster() : await f.Sentinel();
        await recorder.EventAsync(root, "Normal", "AclSync", "Consume the burst");
        await recorder.EventAsync(root, "Normal", "Throttled", "Should be dropped");
        Assert.Equal("AclSync", Assert.Single(await client.ListAsync<Corev1Event>()).Reason);

        int cycles = 0;
        foreach (var token in new[] { "first-token", "second-token", "first-token" })
        {
            async Task RequestRotation<T>(T current) where T : class, IKubernetesObject<V1ObjectMeta>
            {
                current.Metadata.Annotations = new Dictionary<string, string> { [Request] = token };
                await client.UpdateAsync(current);
            }
            if (cluster) await RequestRotation(await f.Cluster());
            else await RequestRotation(await f.Sentinel());
            var old = InternalCredentialBundle.FromSecret(await f.Acl());
            for (var i = 0; i < 5; i++) await controller.ReconcileAsync(new(TopologyFixture.Key));
            var acl = await f.Acl();
            var credentials = InternalCredentialBundle.FromSecret(acl);
            Assert.NotEqual(old.OperatorPrimaryPassword, credentials.OperatorPrimaryPassword);
            Assert.Null(credentials.OperatorSecondaryPassword);
            Assert.Equal(token, acl.Metadata.Annotations["valkey-cube.io/operator-rotation-token"]);
            var events = await client.ListAsync<Corev1Event>();
            cycles++;
            foreach (var reason in new[] { Started, Pending, Completed })
            {
                var delivered = events.Where(e => e.Reason == reason).ToArray();
                Assert.Equal(cycles, delivered.Length);
                Assert.All(delivered, e =>
                {
                    Assert.Equal(1, e.Count);
                    Assert.Equal("Normal", e.Type);
                    Assert.Equal(root.Kind, e.InvolvedObject.Kind);
                    Assert.Equal(root.Metadata.Uid, e.InvolvedObject.Uid);
                    Assert.Equal(root.Metadata.Name, e.InvolvedObject.Name);
                    Assert.Equal(root.Metadata.NamespaceProperty, e.Metadata.NamespaceProperty);
                    Assert.DoesNotContain(token, e.Metadata.Name + e.Message);
                    Assert.DoesNotContain(credentials.OperatorPrimaryPassword, e.Metadata.Name + e.Message);
                });
            }
        }
    }

    [Theory]
    [InlineData(Started, false)]
    [InlineData(Pending, false)]
    [InlineData(Completed, false)]
    [InlineData(Completed, true)]
    public async Task EventFailureSurvivesRestartWithoutRepeatingRotation(string reason, bool lostResponse)
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        var root = await f.Cluster();
        root.Metadata.Annotations = new Dictionary<string, string> { [Request] = "first" };
        await f.Client.UpdateAsync(root);
        var fault = new EventFailureClient(f.Client, reason, lostResponse);
        var controller = new ValkeyClusterReconciler(fault, fault.Scheme, probe: f, timeProvider: f.Clock, transport: f.Wire);
        for (int i = 0; i < 4; i++) await controller.ReconcileAsync(new(TopologyFixture.Key));

        var retired = InternalCredentialBundle.FromSecret(await f.Acl());
        Assert.Null(retired.OperatorSecondaryPassword);
        Assert.True(fault.Attempts.Count >= 2);
        var name = Assert.Single(fault.Attempts.Distinct());
        var events = await f.Client.ListAsync<Corev1Event>();
        if (lostResponse) Assert.Single(events, e => e.Metadata.Name == name);
        else Assert.DoesNotContain(events, e => e.Reason == reason);

        root = await f.Cluster();
        root.Metadata.Annotations[Request] = "second";
        await f.Client.UpdateAsync(root);
        await controller.ReconcileAsync(new(TopologyFixture.Key));
        Assert.Equal(retired, InternalCredentialBundle.FromSecret(await f.Acl()));

        // The original fixture controller has no in-memory state from the rotation.
        await f.Turn();
        events = await f.Client.ListAsync<Corev1Event>();
        Assert.Single(events, e => e.Metadata.Name == name && e.Reason == reason);
        Assert.Single(events, e => e.Reason == Completed);
        Assert.Equal(retired.OperatorPrimaryPassword, InternalCredentialBundle.FromSecret(await f.Acl()).OperatorSecondaryPassword);
        await f.Turn();
        await f.Turn();
        await f.Turn();
        events = await f.Client.ListAsync<Corev1Event>();
        foreach (var phase in new[] { Started, Pending, Completed })
            Assert.Equal(2, events.Count(e => e.Reason == phase));

        // Once acknowledged, normal Event expiry must not trigger a new create.
        foreach (var evt in events) await f.Client.DeleteAsync(evt);
        await f.Turn();
        Assert.Empty(await f.Client.ListAsync<Corev1Event>());
    }

    private sealed class EventFailureClient(IKubeClient client, string reason, bool lostResponse) : IKubeClient
    {
        internal List<string> Attempts { get; } = [];

        async Task IWriter.CreateAsync<T>(T obj, CreateOptions? options, CancellationToken ct)
        {
            if (obj is Corev1Event evt && evt.Reason == reason)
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
}
