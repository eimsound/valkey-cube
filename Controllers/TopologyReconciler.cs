using System.Collections.Concurrent;
using ControllerRuntime;
using ControllerRuntime.Client;
using ControllerRuntime.Manager;
using ControllerRuntime.Reconcile;
using ControllerRuntime.Recorder;
using k8s;
using k8s.Models;
using KubeMachinery.Meta;
using KubeMachinery.Schema;
using Microsoft.Extensions.Logging;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using ValkeyCube.Execution;
using ValkeyCube.Metrics;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;

namespace ValkeyCube.Controllers;

internal sealed partial class TopologyReconciler<T>(IKubeClient client, IReader reader, TransitionExecutor executor,
    IValkeyNodeProbe? probe, IRestMapper? mapper, IEventRecorder? recorder, ValkeyOperatorMetrics? metrics,
    TimeProvider? clock, ILogger? logger) where T : class, IKubernetesObject<V1ObjectMeta>
{
    private static readonly string Kind = typeof(T) == typeof(ValkeyCluster)
        ? ValkeyTargetKinds.ValkeyCluster : ValkeyTargetKinds.ValkeySentinel;
    private const string Finalizer = "valkey.valkey-cube.io/finalizer";
    private readonly ConcurrentDictionary<NamespacedName, (string Uid, TopologyPolicyTracker Tracker)> trackers = new();
    private DateTimeOffset Now => clock?.GetUtcNow() ?? executor.State.Now;

    private static WorkloadTarget Target(T resource) => resource is ValkeyCluster c ? new(c) : new((ValkeySentinel)(object)resource);
    private static bool Active(ValkeyOperationRecord? op) => op is { Phase: not ("Succeeded" or "Failed") };
    private static ReconcileResult After(double seconds) => ReconcileResult.After(TimeSpan.FromSeconds(Math.Clamp(seconds, 1, 30)));

    internal void SetupWithManager(IManager mgr, IReconciler controller)
    {
        Ctrl.NewControllerManagedBy(mgr).For<T>().Named(Kind.ToLowerInvariant())
            .Owns<V1Pod>().Owns<V1Service>().Owns<V1Secret>().Owns<V1ConfigMap>().Owns<V1PodDisruptionBudget>()
            .Watches<V1PersistentVolumeClaim>(p => p.Metadata.Labels is { } labels &&
                labels.TryGetValue(WorkloadLabels.Kind, out var kind) && kind == Kind &&
                labels.TryGetValue(WorkloadLabels.Target, out var name) && !string.IsNullOrWhiteSpace(name)
                    ? [new ReconcileRequest(p.Metadata.NamespaceProperty, name)] : [])
            .Watches<ValkeyUser>(MapUser)
            .Watches<V1Secret>(MapSecret)
            .Complete(controller);
    }

    private static IEnumerable<ReconcileRequest> MapUser(ValkeyUser user) =>
        user.Spec?.TargetRef is { } reference && reference.Kind == Kind && !string.IsNullOrWhiteSpace(reference.Name)
            ? [new(user.Metadata.NamespaceProperty, reference.Name)] : [];

    // The runtime's watch delegates are synchronous. Both lists are informer-backed.
    private IEnumerable<ReconcileRequest> MapSecret(V1Secret secret)
    {
        var ns = secret.Metadata.NamespaceProperty;
        var name = secret.Metadata.Name;
        var options = new ListOptions { Namespace = ns };
        var targets = client.ListAsync<T>(options).GetAwaiter().GetResult();
        var users = client.ListAsync<ValkeyUser>(options).GetAwaiter().GetResult();
        return targets.Where(r => Target(r).TlsSecret == name).Select(r => new ReconcileRequest(ns, r.Metadata.Name))
            .Concat(users.Where(u => u.Spec?.PasswordSecretRef.Name == name).SelectMany(MapUser)).Distinct();
    }

    private void Forget(ReconcileRequest request)
    {
        trackers.TryRemove(request.NamespacedName, out _);
        metrics?.Remove(request.Namespace, request.Name, Kind);
    }

    internal async Task<ReconcileResult> ReconcileAsync(ReconcileRequest request, CancellationToken ct)
    {
        for (int pass = 0; pass < 2; pass++)
        {
            T resource;
            try { resource = await reader.GetAsync<T>(request.NamespacedName, ct); }
            catch (Exception e) when (KubeErrorHelper.IsNotFound(e))
            {
                Forget(request);
                return ReconcileResult.Empty;
            }

            if (resource.Metadata.DeletionTimestamp != null)
                return await FinalizeAsync(resource, request, ct);
            if (!ControllerUtil.ContainsFinalizer(resource, Finalizer))
            {
                var patch = new MergeFromPatch(resource, optimisticLock: true);
                ControllerUtil.AddFinalizer(resource, Finalizer);
                await client.PatchAsync(resource, patch, cancellationToken: ct);
                return ReconcileResult.RequeueNow();
            }

            var target = Target(resource);
            var tracker = trackers.AddOrUpdate(request.NamespacedName, _ => (target.Uid, new()),
                (_, old) => old.Uid == target.Uid ? old : (target.Uid, new())).Tracker;
            var warnings = await ProjectEcosystemAsync(resource, target, ct);
            var users = await ResolveUsersAsync(target, ct);
            if (users.Any(u => ValkeyAclPolicy.GetValidationError(u.Spec) != null) ||
                users.Select(u => u.Spec.Username).Distinct(StringComparer.Ordinal).Count() != users.Count)
                return await CredentialErrorAsync(resource, "InvalidApplicationAcl", "Application ACLs contain duplicate or invalid users", ct);
            var secret = await ReadAsync<V1Secret>(target, target.Names.Acl, ct);
            if (secret == null)
            {
                await new WorkloadProjector(client, target).ApplyFilesAsync(InternalCredentialBundle.Generate(), users, null, ct);
                secret = await reader.GetAsync<V1Secret>(new(target.Namespace, target.Names.Acl), ct);
            }

            if (secret.Metadata.Labels?.TryGetValue(WorkloadLabels.TargetUid, out var owner) == true && owner != target.Uid ||
                    secret.Metadata.OwnerReferences?.Any(r => r.Controller == true && r.Uid != target.Uid) == true)
                return await CredentialErrorAsync(resource, "ForeignAclSecret", "Internal ACL Secret belongs to another target", ct);
            InternalCredentialBundle credentials;
            try
            {
                credentials = InternalCredentialBundle.FromSecret(secret);
            }
            catch (Exception e) when (e is ArgumentException or InvalidOperationException)
            {
                return await CredentialErrorAsync(resource, "InvalidAclSecret", "Internal ACL Secret contains invalid credentials", ct);
            }

            var rotation = Annotation(resource, "rotate-operator-credentials");
            if (!string.IsNullOrWhiteSpace(rotation) && rotation != Annotation(secret, "operator-rotation-token") &&
                credentials.OperatorSecondaryPassword == null && !Active(Operation(resource)))
            {
                credentials = credentials with
                {
                    OperatorSecondaryPassword = credentials.OperatorPrimaryPassword,
                    OperatorPrimaryPassword = InternalCredentialBundle.GeneratePassword()
                };
                await RotateAsync(resource, secret, credentials, rotation, ct);
            }

            var snapshot = await ObserveAsync(resource, ct);
            var config = await ReadAsync<V1ConfigMap>(target, target.Names.Config, ct);
            bool missing = config?.Data?.ContainsKey(PodBuilder.Guard) != true ||
                target.Sentinel != null && !config.Data.ContainsKey(PodBuilder.VoterConfig);
            var op = snapshot.Operation;
            var now = Now;
            var policy = tracker.Observe(snapshot, now, executor.State.TryGetDispatchedStep(target.Uid, op), missing,
                credentials.OperatorSecondaryPassword != null, Annotation(resource, "replace-member-volume"), metrics);
            bool bootstrap = Initial(resource) || Health(snapshot) == TopologyHealthVerdict.Unbootstrapped;
            string progressing = bootstrap ? "Bootstrapping" : "Progressing";

            async Task<ReconcileResult> Finish(string phase, string reason, string message, double delay,
                TransitionPlan? plan = null, bool? active = null)
            {
                await PublishAsync(resource, snapshot, phase, reason, message, warnings, plan, active ?? Active(op), ct);
                return After(delay);
            }

            if (op is { RequestUid: null, Phase: "Preparing" or "Dispatched" or "Verifying" } ||
                op is { Kind: "AclSync", RequestUid: not null } && Active(op) && executor.AclExpired(op))
            {
                if (pass != 0) return After(1);
                var verified = await executor.VerifyAsync(snapshot, policy, ct);
                if (verified is ExecutionStatus.Succeeded or ExecutionStatus.PreconditionFailed)
                {
                    if (verified == ExecutionStatus.Succeeded && policy.DispatchedStep is ControlledClusterFailoverStep or ControlledSentinelFailoverStep)
                        tracker.FailedOver(now);
                    continue;
                }
                if (snapshot.Plan(now, policy) is PlanDecision.Blocked { Kind: PlanBlockKind.VerificationTimedOut } timeout)
                    return await Finish("Degraded", timeout.Kind.ToString(), timeout.Reason, 10);
                return await Finish(progressing, "AwaitingObservation", "Waiting for the dispatched step to converge", 2);
            }

            if (resource is ValkeyCluster { Spec.ShardAutoscaling.Enabled: true, Spec.Maintenance.Paused: false } cluster &&
                Health(snapshot) == TopologyHealthVerdict.Healthy && !Active(op) &&
                await ScaleAsync(cluster, snapshot, tracker, now, policy, ct)) return ReconcileResult.RequeueNow();

            switch (snapshot.Plan(now, policy))
            {
                case PlanDecision.Execute(var plan):
                    var result = await executor.ExecuteAsync(snapshot, plan, credentials, users, ct);
                    bool failed = result is ExecutionStatus.BlockedByDisruptionBudget or ExecutionStatus.Failed;
                    recorder?.Event(resource, failed ? "Warning" : "Normal", plan.OperationKind, $"Transition execution returned {result}");
                    metrics?.RecordOperationExecution(Kind, plan.OperationKind, result);
                    bool dispatched = result is ExecutionStatus.AwaitingObservation or ExecutionStatus.AmbiguousOutcomeAwaitingObservation;
                    if (dispatched || result == ExecutionStatus.Succeeded) tracker.Dispatched(plan, now);
                    return await Finish(failed ? "Degraded" : progressing, plan.OperationKind, result.ToString(),
                        dispatched ? 2 : result is ExecutionStatus.Succeeded or ExecutionStatus.PreconditionFailed ? 1 : 5,
                        dispatched || result == ExecutionStatus.Succeeded ? plan : null,
                        dispatched || result == ExecutionStatus.BlockedByDisruptionBudget ||
                        Active(op) && (result == ExecutionStatus.Blocked || op?.Kind == "BackupBarrier"));
                case PlanDecision.Paused paused:
                    return await Finish("Paused", "MaintenancePaused", paused.Reason, 30);
                case PlanDecision.Blocked block:
                    var phase = block.Kind switch
                    {
                        PlanBlockKind.RecoveryRequired => "RecoveryRequired",
                        _ when Health(snapshot) == TopologyHealthVerdict.RecoveryRequired => "RecoveryRequired",
                        PlanBlockKind.AwaitingBootstrapRestore => "Bootstrapping",
                        PlanBlockKind.AmbiguousTopology or PlanBlockKind.VerificationTimedOut or PlanBlockKind.ZoneQuorumUnsafe
                            or PlanBlockKind.MemoryCeilingExceeded or PlanBlockKind.FlapCircuitOpen => "Degraded",
                        _ => progressing
                    };
                    return await Finish(phase, block.Kind.ToString(), block.Reason, block.RequeueAfter?.TotalSeconds ?? 10);
                case PlanDecision.NoOp noop:
                    if (noop.CanRetireOperatorSecondaryPassword && credentials.OperatorSecondaryPassword != null && !Active(op))
                    {
                        await RotateAsync(resource, secret, credentials with { OperatorSecondaryPassword = null }, null, ct);
                        return await Finish("Progressing", "OperatorCredentialRotationCompleted", "Removing the retired credential", 1);
                    }
                    string steady = Health(snapshot) switch
                    {
                        TopologyHealthVerdict.Healthy => "Ready",
                        TopologyHealthVerdict.Degraded => "Degraded",
                        _ => "Bootstrapping"
                    };
                    var reasons = snapshot.Cluster?.Reasons ?? snapshot.Sentinel!.Reasons;
                    var detail = steady == "Ready" ? "Desired topology converged" :
                        reasons.Count > 0 ? string.Join(", ", reasons.Take(5)) : noop.Reason;
                    return await Finish(steady, steady, detail, 15);
            }
        }
        return After(1);
    }

    private async Task<bool> ScaleAsync(ValkeyCluster cluster, ExecutionSnapshot snapshot, TopologyPolicyTracker tracker,
        DateTimeOffset now, PlanningPolicyContext policy, CancellationToken ct)
    {
        var spec = cluster.Spec!;
        int zones = snapshot.Cluster!.Shards.SelectMany(s => s.Members).Select(m => m.Zone)
            .OfType<Observation<string>.Known>().Select(z => z.Value).Distinct().Count();
        if (ShardAutoscalingPlanner.Evaluate(spec.ShardAutoscaling!, spec.Shards, spec.Placement, now, policy, zones)
            is not ShardRecommendation.Scale(var count) || count == spec.Shards) return false;
        var meta = cluster.Metadata;
        try
        {
            await client.ApplyAsync(ValkeyClusterApplyConfiguration.Create(meta.Name, meta.NamespaceProperty)
                .WithUid(meta.Uid).WithSpec(ValkeyClusterSpecApplyConfiguration.Create().WithShards(count)),
                new() { FieldManager = FieldManagers.ShardAutoscaler, Force = false }, ct);
        }
        catch (Exception e) when (KubeErrorHelper.IsConflict(e))
        {
            recorder?.Event(cluster, "Warning", "ShardAutoscalingConflict", "Another field manager owns spec.shards");
            return false;
        }
        tracker.Scaled(now);
        recorder?.Event(cluster, "Normal", "ShardAutoscaled", $"Requested {count} shards");
        return true;
    }
}
