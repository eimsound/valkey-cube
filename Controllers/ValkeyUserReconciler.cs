using System.Security.Cryptography;
using System.Text;
using ControllerRuntime.Client;
using ControllerRuntime.Handler;
using ControllerRuntime.Manager;
using ControllerRuntime.Reconcile;
using ControllerRuntime.Recorder;
using ControllerRuntime;
using KubeMachinery.Annotations;
using KubeMachinery.Meta;
using KubeMachinery.Schema;
using Microsoft.Extensions.Logging;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Metrics;
using ValkeyCube.Observation;
using ValkeyCube.Workloads;
using k8s.Models;
using static ValkeyCube.Controllers.Peripheral;

namespace ValkeyCube.Controllers;

[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyusers"], Verbs = ["get", "list", "watch", "patch"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyusers/status"], Verbs = ["patch"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyusers/finalizers"], Verbs = ["update"])]
public sealed class ValkeyUserReconciler(IKubeClient client, Scheme scheme, ILogger<ValkeyUserReconciler>? logger,
    IReader? apiReader, PeripheralOperationCoordinator? coordinator = null, IValkeyNodeProbe? probe = null,
    IEventRecorder? recorder = null,
    ValkeyOperatorMetrics? metrics = null, TimeProvider? clock = null) : IReconciler
{
    public ValkeyUserReconciler(IKubeClient client, Scheme scheme, ILogger<ValkeyUserReconciler>? logger = null)
        : this(client, scheme, logger, client) { }

    private readonly IReader reader = apiReader ?? client;
    private const string Finalizer = "valkey.valkey-cube.io/user-finalizer";
    private readonly PeripheralOperationCoordinator operations = coordinator ??
        new(new(new(client, clock), new LiveValkeyExecutionTransport(apiReader ?? client)));

    public async Task<ReconcileResult> ReconcileAsync(ReconcileRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(scheme);
        logger?.LogDebug("Reconciling ValkeyUser {Key}", request.NamespacedName);
        var resource = await reader.ReadAsync<ValkeyUser>(request.NamespacedName, ct);
        if (resource?.Spec is not { } spec) return ReconcileResult.Empty;
        var meta = resource.Metadata;
        var ns = meta.NamespaceProperty;
        var uid = meta.Uid;
        var now = (clock ?? TimeProvider.System).GetUtcNow();
        bool deleting = meta.DeletionTimestamp != null;
        if (!ControllerUtil.ContainsFinalizer(resource, Finalizer))
            return deleting ? ReconcileResult.Empty : await client.FinalizerAsync(resource, Finalizer, ct);
        var status = Project<ValkeyUserStatusApplyConfiguration>(resource.Status);
        status.ObservedGeneration = meta.Generation;

        async Task<ReconcileResult> Publish(string reason, int? delay = null, bool degraded = false, string? message = null)
        {
            status.Conditions = Conditions(meta, resource.Status?.Conditions, now, reason, reason == "AclApplied", degraded, message);
            if (!Same(resource.Status, status))
            {
                await client.Status().ApplyAsync(ValkeyUserApplyConfiguration.Create(meta.Name, ns)
                    .WithUid(uid).WithResourceVersion(meta.ResourceVersion).WithStatus(status),
                    new ApplyOptions { FieldManager = FieldManagers.UserController, Force = true }, ct);
                if (degraded) recorder?.Event(resource, "Warning", reason, message ?? reason);
            }
            return delay.HasValue ? After(delay.Value) : ReconcileResult.Empty;
        }

        var target = await reader.ResolveAsync(ns, spec.TargetRef, ct);
        if (deleting && (target == null || target.Deleting || target.Uid != status.TargetUid))
            return await client.FinalizerAsync(resource, Finalizer, ct);
        if (target == null) return await Publish("AwaitingTarget", 5);
        if (status.TargetUid != null && target.Uid != status.TargetUid)
            return await Publish("TargetUidMismatch", degraded: true);
        status.TargetUid = target.Uid;
        if (target.Paused) return await Publish("TargetPaused", deleting ? 10 : 20);
        if (target.Deleting) return await Publish("TargetNotReady", 5);
        if (ValkeyAclPolicy.GetValidationError(spec) != null)
            return deleting ? await client.FinalizerAsync(resource, Finalizer, ct) : await Publish("InvalidAcl", degraded: true);

        var candidates = await reader.CandidatesAsync(target.Workload, ct);
        if (!deleting && !candidates.Any(u => u.Metadata.Uid == uid))
            return await Publish("DuplicateUsername", degraded: true);
        var users = await reader.UsersAsync(ns, candidates, ct);
        var app = users.SingleOrDefault(u => u.Spec.Username == spec.Username);
        if (!deleting && app == null) return await Publish("PasswordUnavailable", 5, true);
        var secret = await reader.ReadAsync<V1Secret>(new(ns, target.Workload.Names.Acl), ct);
        if (secret == null)
            return deleting ? await client.FinalizerAsync(resource, Finalizer, ct) : await Publish("TargetNotReady", 5);
        if (!target.OwnsAcl(secret)) return await Publish("ForeignAclSecret", 10, true);
        if (resource.Status?.TargetUid == null) return await Publish("TargetBound", 1);

        // Let DP4 compare the exact same set of valid, winning ACL declarations that DP6 projects.
        var view = new AclReader(reader, candidates);
        var snapshot = await target.ObserveAsync(view, probe, ct);
        var data = Data(snapshot);
        if (data.Length == 0)
        {
            if (deleting && !(await reader.ListAsync<V1Pod>(new() { Namespace = ns }, ct)).Any(p =>
                PeripheralTarget.Label(p, WorkloadLabels.TargetUid) == target.Uid &&
                PeripheralTarget.Label(p, WorkloadLabels.Tier) != "sentinel"))
                return await client.FinalizerAsync(resource, Finalizer, ct);
            return await Publish("TargetNotReady", 5);
        }

        string? revision = deleting ? null : Hash(FormattableString.Invariant(
            $"{target.Uid}\n{meta.Generation}\n{spec.Username}\n{spec.Enabled}\n{spec.DisconnectOnRevoke}\n{string.Join('\n', spec.AclRules)}\n{Hash(app!.Password)}"));
        if (!deleting && status.AppliedRevision == revision && data.All(m => m.Live?.AclDrifted == false))
        {
            status.AppliedMembers = data.Length;
            status.FailedMembers = null;
            return await Publish("AclApplied", 30);
        }

        if (Credentials(secret) is not { } credentials) return await Publish("InvalidAclSecret", 5, true);
        var requestId = deleting ? $"{uid}:delete:{meta.ResourceVersion}" : $"{uid}:{revision}";
        // The operation checkpoint limits requestUid to 64 characters.
        var result = await operations.ExecuteAclUserSyncAsync(snapshot, requestId.Length <= 64 ? requestId : Hash(requestId),
            credentials, users, deleting ? [spec] : [], ct);
        metrics?.RecordOperationExecution(target.Workload.Names.Kind, "AclSync", result.Status);
        if (deleting)
            return result.Status == ExecutionStatus.Succeeded ? await client.FinalizerAsync(resource, Finalizer, ct) : After(5);

        status.AppliedMembers = result.Applied.Count == 0 && result.Failed.Count == 0 ? null : result.Applied.Count;
        status.FailedMembers = result.Failed.Count == 0 ? null : result.Failed.Take(256).ToList();
        if (result.Status != ExecutionStatus.Succeeded)
            return await Publish("AclSyncPending", 5, result.Status == ExecutionStatus.Failed);
        var fresh = await reader.ResolveAsync(ns, spec.TargetRef, ct);
        if (fresh?.Uid != target.Uid) return After(1);
        data = Data(await fresh.ObserveAsync(view, probe, ct));
        if (data.Length == 0 || data.Any(m => m.Live?.AclDrifted != false))
            return await Publish("VerifyingAcl", 2);
        status.AppliedRevision = revision;
        return await Publish("AclApplied", 30);
    }

    private static string Hash(string input) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(input)));

    private static ObservedMember[] Data(ExecutionSnapshot snapshot) =>
        (snapshot.Cluster is { } c ? c.Shards.SelectMany(s => s.Members).Concat(c.Readers) :
            snapshot.Sentinel!.Core.Concat(snapshot.Sentinel.Readers))
        .Where(m => !m.PodTerminating && m.PodPresence == ObjectPresence.Present).ToArray();

    private sealed class AclReader(IReader source, List<ValkeyUser> users) : IReader
    {
        public Task<T> GetAsync<T>(NamespacedName key, CancellationToken cancellationToken = default)
            where T : class, k8s.IKubernetesObject<V1ObjectMeta> => source.GetAsync<T>(key, cancellationToken);

        public Task<IReadOnlyList<T>> ListAsync<T>(ListOptions? options = null, CancellationToken cancellationToken = default)
            where T : class, k8s.IKubernetesObject<V1ObjectMeta> => typeof(T) == typeof(ValkeyUser)
                ? Task.FromResult((IReadOnlyList<T>)(object)users) : source.ListAsync<T>(options, cancellationToken);
    }

    private IEnumerable<ReconcileRequest> Map(V1ObjectMeta meta, string? kind, CancellationToken ct) =>
        client.ListAsync<ValkeyUser>(new() { Namespace = meta.NamespaceProperty }, ct).GetAwaiter().GetResult()
            .Where(u => kind == null ? u.Spec?.PasswordSecretRef.Name == meta.Name :
                u.Spec?.TargetRef.Kind == kind && u.Spec.TargetRef.Name == meta.Name)
            .Select(u => new ReconcileRequest(meta.NamespaceProperty, u.Metadata.Name));

    public void SetupWithManager(IManager mgr) => Ctrl.NewControllerManagedBy(mgr).For<ValkeyUser>().Named("valkeyuser")
        .Watches<V1Secret>(new EnqueueRequestsFromMapFunc<V1Secret>((s, ct) => Map(s.Metadata, null, ct)))
        .Watches<ValkeyCluster>(new EnqueueRequestsFromMapFunc<ValkeyCluster>((c, ct) => Map(c.Metadata, c.Kind, ct)))
        .Watches<ValkeySentinel>(new EnqueueRequestsFromMapFunc<ValkeySentinel>((s, ct) => Map(s.Metadata, s.Kind, ct)))
        .Complete(this);
}
