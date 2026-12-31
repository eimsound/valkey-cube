using System.Collections.Concurrent;
using ControllerRuntime;
using ControllerRuntime.Client;
using ControllerRuntime.Handler;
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
    TimeProvider? clock, ILogger? logger, ObservationOptions observationOptions) where T : class, IKubernetesObject<V1ObjectMeta>
{
    private static readonly string Kind = typeof(T) == typeof(ValkeyCluster)
        ? ValkeyTargetKinds.ValkeyCluster : ValkeyTargetKinds.ValkeySentinel;
    private const string Finalizer = "valkey.valkey-cube.io/finalizer";
    private readonly ConcurrentDictionary<NamespacedName, (string Uid, TopologyPolicyTracker Tracker)> trackers = new();
    private readonly AclReloadRetry aclRetry = AclReloadRetry.For(client);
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
            .Watches<ValkeyUser>(MapUser, ValkeyUserReconciler.InputChanges<ValkeyUser>())
            .Watches<V1Secret>(new EnqueueRequestsFromMapFunc<V1Secret>(MapSecret))
            .Complete(controller);
    }

    private static IEnumerable<ReconcileRequest> MapUser(ValkeyUser user) =>
        user.Spec?.TargetRef is { } reference && reference.Kind == Kind && !string.IsNullOrWhiteSpace(reference.Name)
            ? [new(user.Metadata.NamespaceProperty, reference.Name)] : [];

    // The runtime's watch delegates are synchronous. Both lists are informer-backed.
    private IEnumerable<ReconcileRequest> MapSecret(V1Secret secret, CancellationToken ct)
    {
        var ns = secret.Metadata.NamespaceProperty;
        var name = secret.Metadata.Name;
        var options = new ListOptions { Namespace = ns };
        var targets = client.ListAsync<T>(options, ct).GetAwaiter().GetResult();
        var users = client.ListAsync<ValkeyUser>(options, ct).GetAwaiter().GetResult();
        return targets.Where(r => !string.IsNullOrWhiteSpace(r.Metadata.Uid) &&
                (r is ValkeyCluster { Spec: not null } or ValkeySentinel { Spec: not null }) &&
                Target(r).TlsSecret == name)
            .Select(r => new ReconcileRequest(ns, r.Metadata.Name))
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
            await DetachClaimOwnersAsync(target, ct);
            var tracker = trackers.AddOrUpdate(request.NamespacedName, _ => (target.Uid, new()),
                (_, old) => old.Uid == target.Uid ? old : (target.Uid, new())).Tracker;
            var maintenance = target.Cluster?.Maintenance ?? target.Sentinel!.Maintenance;
            bool OwnsAcl(V1Secret acl) =>
                acl.Metadata.Labels?.TryGetValue(WorkloadLabels.TargetUid, out var owner) == true && owner == target.Uid &&
                acl.Metadata.OwnerReferences?.Any(r => r.Controller == true && r.Uid != target.Uid) != true;
            Task<ReconcileResult> ForeignAclAsync() =>
                CredentialErrorAsync(resource, "ForeignAclSecret", "Internal ACL Secret belongs to another target", ct);

            var secret = await ReadAsync<V1Secret>(target, target.Names.Acl, ct);
            if (secret != null && !OwnsAcl(secret)) return await ForeignAclAsync();

            async Task<(ExecutionSnapshot Snapshot, PlanningPolicyContext Policy, DateTimeOffset Now)> ObservePolicyAsync(bool secondary)
            {
                var observed = await ObserveAsync(resource, ct);
                var config = await ReadAsync<V1ConfigMap>(target, target.Names.Config, ct);
                bool missing = config?.Data?.ContainsKey(PodBuilder.Guard) != true ||
                    target.Sentinel != null && !config.Data.ContainsKey(PodBuilder.VoterConfig);
                var at = Now;
                var step = executor.State.TryGetDispatchedStep(target.Uid, observed.Operation);
                var evidence = tracker.Observe(observed, at, step, missing, secondary,
                    Annotation(resource, "replace-member-volume"), metrics);
                return (observed, evidence, at);
            }

            if (resource is ValkeyCluster clusterResource &&
                await ColdRestartAsync(clusterResource, secret, ct) is { } cold) return cold;

            if (maintenance.Paused)
            {
                // DP5 checks dispatched work first. Keep its checkpoint intact until maintenance ends.
                var (observed, evidence, at) = await ObservePolicyAsync(false);
                // Native failover continues during maintenance.
                if (await executor.ProjectEndpointsAsync(observed, ct) != ExecutionStatus.Succeeded) return After(1);
                var pause = observed.Plan(at, evidence) as PlanDecision.Paused;
                await PublishAsync(resource, observed, "Paused", "MaintenancePaused",
                    pause?.Reason ?? maintenance.Reason ?? "Maintenance paused", [], null, Active(observed.Operation), ct);
                return After(30);
            }

            var warnings = await ProjectEcosystemAsync(resource, target, ct);
            var selection = await AclUserSelection.ReadAsync(reader, target, ct);
            var users = selection.Applications;
            if (secret == null)
            {
                await new WorkloadProjector(client, target).ApplyFilesAsync(InternalCredentialBundle.Generate(), users, null, ct);
                secret = await reader.GetAsync<V1Secret>(new(target.Namespace, target.Names.Acl), ct);
                if (!OwnsAcl(secret)) return await ForeignAclAsync();
            }

            InternalCredentialBundle credentials;
            try
            {
                credentials = InternalCredentialBundle.FromSecret(secret);
            }
            catch (Exception e) when (e is ArgumentException or InvalidOperationException)
            {
                return await CredentialErrorAsync(resource, "InvalidAclSecret", "Internal ACL Secret contains invalid credentials", ct);
            }

            await DeliverRotationEventsAsync(resource, secret, ct);
            var rotation = Annotation(resource, "rotate-operator-credentials");
            bool retiring = Annotation(secret, Retiring) != null;
            if (!retiring && Annotation(secret, RotationCompleted.Annotation) == null &&
                !string.IsNullOrWhiteSpace(rotation) && rotation != Annotation(secret, RotationToken) &&
                credentials.OperatorSecondaryPassword == null && !Active(Operation(resource)))
            {
                credentials = credentials with
                {
                    OperatorSecondaryPassword = credentials.OperatorPrimaryPassword,
                    OperatorPrimaryPassword = InternalCredentialBundle.GeneratePassword()
                };
                await StartRotationAsync(resource, secret, credentials, rotation, ct);
            }

            var (snapshot, policy, now) = await ObservePolicyAsync(credentials.OperatorSecondaryPassword != null);
            if (await executor.ProjectEndpointsAsync(snapshot, ct) != ExecutionStatus.Succeeded) return After(1);
            var drain = tracker.ObserveDrain(snapshot, now);
            if (drain.Warn)
                recorder?.Event(resource, "Warning", "ReaderDrainBlocked", "Waiting for verified replacement and withdrawal of retiring Reader endpoints");
            var op = snapshot.Operation;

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
                var verified = await executor.ResumeOrVerifyAsync(snapshot, policy, credentials, ct);
                if (verified is ExecutionStatus.Succeeded or ExecutionStatus.PreconditionFailed)
                {
                    if (verified == ExecutionStatus.Succeeded && policy.DispatchedStep is ControlledClusterFailoverStep or ControlledSentinelFailoverStep)
                        tracker.FailedOver(now);
                    continue;
                }
                if (snapshot.Plan(now, policy) is PlanDecision.Blocked { Kind: PlanBlockKind.VerificationTimedOut } timeout)
                    return await Finish("Degraded", timeout.Kind.ToString(), timeout.Reason, 10);
                return await Finish("Progressing", "AwaitingObservation", "Waiting for the dispatched step to converge", 2);
            }

            var assets = snapshot.Cluster?.Artifacts ?? snapshot.Sentinel!.Artifacts;
            // cert-manager may still be issuing the initial Secret while Pods are provisioned.
            if (assets.TlsIssue is { } issue && (target.Tls.IssuerRef == null || issue.Problem != TlsSecretProblem.TlsSecretUnavailable))
            {
                var reason = issue.Problem.ToString();
                var loaded = snapshot.Members.Values.Count(m => m.Live?.TlsRotationStatus == TlsRotationStatus.Converged);
                var message = loaded == 0 ? issue.Message :
                    $"{issue.Message}. The leaf matches the running certificate on {loaded} of {snapshot.Members.Count} members";
                var previous = (resource as ValkeyCluster)?.Status?.Conditions ?? (resource as ValkeySentinel)?.Status?.Conditions;
                if (previous?.Any(c => c.Type == "Degraded" && c.Status == "True" &&
                    c.Reason == reason && c.Message.StartsWith(message, StringComparison.Ordinal)) != true)
                    recorder?.Event(resource, "Warning", reason, message);
                return await Finish(Health(snapshot) == TopologyHealthVerdict.RecoveryRequired ? "RecoveryRequired" : "Degraded",
                    reason, message, 10);
            }

            if (resource is ValkeyCluster { Spec.ShardAutoscaling.Enabled: true } cluster &&
                Health(snapshot) == TopologyHealthVerdict.Healthy && !Active(op) &&
                await ScaleAsync(cluster, snapshot, tracker, now, policy, ct)) return ReconcileResult.RequeueNow();

            switch (snapshot.Plan(now, policy))
            {
                case PlanDecision.Execute(var plan):
                    if (drain.Remaining > TimeSpan.Zero && plan.Steps.OfType<EvictMemberPodStep>().Any(step =>
                        step.PvcTransition == PvcLifecycleTransition.WhenScaled &&
                        snapshot.Members[step.MemberName].Tier == MemberTier.Reader))
                    {
                        await PublishAsync(resource, snapshot, "Progressing", "DrainingReaders",
                            "Waiting for verified endpoint handoff and the Reader drain interval", warnings, null, Active(op), ct);
                        return ReconcileResult.After(drain.Remaining);
                    }
                    string? aclRequest = null;
                    ObservedMember[] reload = [];
                    if (plan.OperationKind == "AclSync")
                    {
                        aclRequest = selection.RequestId(target, credentials);
                        reload = plan.Steps.OfType<AclLoadStep>().Select(s => snapshot.Members[s.TargetMember]).ToArray();
                        // Root watch events bypass RequeueAfter. Wait before writing even
                        // the Preparing checkpoint, which would enqueue another turn.
                        int remaining = aclRetry.RetryWindow(snapshot, aclRequest, reload, Now).Remaining;
                        if (remaining > 0) return After(remaining);

                        // Selection and the observation read Secrets independently.
                        // A rotation during probing invalidates the planned file.
                        var observed = snapshot.Cluster?.Artifacts ?? snapshot.Sentinel!.Artifacts;
                        var latest = await ReadAsync<V1Secret>(target, target.Names.Acl, ct);
                        if (latest == null || !OwnsAcl(latest) || Peripheral.Credentials(latest) != credentials ||
                            latest.Metadata.ResourceVersion != observed.AclSecretResourceVersion ||
                            !selection.Observed.SequenceEqual(observed.Users) ||
                            !selection.Observed.SequenceEqual((await AclUserSelection.ReadAsync(reader, target, ct)).Observed))
                            return After(1);
                    }
                    var (result, rejection, retry) = await executor.ExecuteWithDetailsAsync(snapshot, plan, credentials, users, ct);
                    if (aclRequest != null && result == ExecutionStatus.Succeeded)
                        aclRetry.Loaded(target.Uid, aclRequest, null, reload, Now);
                    if (rejection is { Phase: "Failed" })
                    {
                        var reason = plan.OperationKind + "Failed";
                        var message = result == ExecutionStatus.Blocked
                            ? TransitionFailure.FromCheckpoint(plan, rejection) : rejection.Message!;
                        if (result != ExecutionStatus.Blocked)
                        {
                            logger?.LogWarning(
                                "{Kind} {Namespace}/{Name} operation {Operation} step {StepId} failed on attempt {Attempt}. " +
                                "{Failure}. Retry in {RetrySeconds}s",
                                Kind, request.Namespace, request.Name, plan.OperationKind, rejection.CurrentStepId,
                                rejection.Attempt, message, Math.Ceiling(retry.TotalSeconds));
                            recorder?.Event(resource, "Warning", reason, message);
                            metrics?.RecordOperationExecution(Kind, plan.OperationKind, result);
                        }
                        // Preserve newly allocated IDs after the PVC was projected.
                        // Otherwise each watch can allocate another member and claim.
                        bool allocated = result == ExecutionStatus.Failed && plan.OperationKind != "Bootstrap" &&
                            rejection.TargetMember is { } name && !snapshot.Members.ContainsKey(name) &&
                            plan.Steps.OfType<EnsureMemberStep>().Any(s => s.StepId == rejection.CurrentStepId);
                        return await Finish("Degraded", reason, message, retry.TotalSeconds, allocated ? plan : null, active: false);
                    }
                    bool failed = result is ExecutionStatus.BlockedByDisruptionBudget or ExecutionStatus.Failed;
                    recorder?.Event(resource, failed ? "Warning" : "Normal", plan.OperationKind, $"Transition execution returned {result}");
                    metrics?.RecordOperationExecution(Kind, plan.OperationKind, result);
                    bool dispatched = result is ExecutionStatus.AwaitingObservation or ExecutionStatus.AmbiguousOutcomeAwaitingObservation;
                    if (dispatched || result == ExecutionStatus.Succeeded) tracker.Dispatched(plan, now);
                    var handoff = result == ExecutionStatus.Succeeded && plan.Steps is [ProjectInfrastructureStep] &&
                        snapshot.Endpoints.Read.Reason is ReadRouteReason.SwitchingToReaders or ReadRouteReason.SwitchingToCore;
                    var outcome = await Finish(failed ? "Degraded" : "Progressing",
                        handoff ? snapshot.Endpoints.Read.Reason.ToString() : plan.OperationKind,
                        handoff ? $"Waiting to observe the new selector on {target.Names.Read}" : rejection?.Message ?? result.ToString(),
                        dispatched ? 2 : result is ExecutionStatus.Succeeded or ExecutionStatus.PreconditionFailed ? 1 : 5,
                        dispatched || result == ExecutionStatus.Succeeded ? plan : null,
                        dispatched || result == ExecutionStatus.BlockedByDisruptionBudget ||
                        Active(op) && (result == ExecutionStatus.Blocked || op?.Kind == "BackupBarrier"));
                    // A successful LOAD can still read the overlap file. Reobserve
                    // the current root, Secret and processes before declaring retirement.
                    if (retiring && aclRequest != null && result == ExecutionStatus.Succeeded && pass == 0) continue;
                    return outcome;
                case PlanDecision.Blocked block:
                    var phase = block.Kind switch
                    {
                        PlanBlockKind.RecoveryRequired => "RecoveryRequired",
                        _ when Health(snapshot) == TopologyHealthVerdict.RecoveryRequired => "RecoveryRequired",
                        PlanBlockKind.AmbiguousTopology or PlanBlockKind.VerificationTimedOut or PlanBlockKind.ZoneQuorumUnsafe
                            or PlanBlockKind.MemoryCeilingExceeded or PlanBlockKind.FlapCircuitOpen => "Degraded",
                        _ => "Progressing"
                    };
                    return await Finish(phase, block.Kind.ToString(), block.Reason, block.RequeueAfter?.TotalSeconds ?? 10);
                case PlanDecision.NoOp noop:
                    aclRetry.Verified(target.Uid);
                    if (op is { RequestUid: null, Phase: "Blocked" })
                    {
                        if (pass != 0 || await executor.VerifyAsync(snapshot, policy, ct) != ExecutionStatus.Succeeded)
                            return After(1);
                        continue;
                    }
                    if (noop.CanRetireOperatorSecondaryPassword && credentials.OperatorSecondaryPassword != null && !Active(op))
                    {
                        await RetireSecondaryAsync(resource, secret, ct);
                        return await Finish("Progressing", RetirementPending.Reason, RetirementPending.Message, 1);
                    }
                    if (retiring)
                    {
                        var artifacts = snapshot.Cluster?.Artifacts ?? snapshot.Sentinel!.Artifacts;
                        if (Active(op) || credentials.OperatorSecondaryPassword != null ||
                            artifacts.AclSecretResourceVersion != secret.Metadata.ResourceVersion ||
                            snapshot.Members.Count == 0 || snapshot.Members.Values.Any(m => !Present(m) ||
                                m.Live is not { OperatorCredentialUsed: OperatorCredentialUsed.Primary, AclDrifted: false }))
                            return await Finish("Progressing", RetirementPending.Reason, RetirementPending.Message, 2);

                        await CompleteRotationAsync(resource, secret, ct);
                    }
                    string steady = Health(snapshot) switch
                    {
                        TopologyHealthVerdict.Healthy => "Ready",
                        TopologyHealthVerdict.Degraded => "Degraded",
                        _ => "Progressing"
                    };
                    // Bootstrap and selector repair must run before Kubernetes can publish the read route.
                    if (steady == "Ready")
                        await new WorkloadProjector(client, target).ApplyInfrastructureAsync(
                            snapshot.Cluster?.Shards.Select(shard => shard.ShardId), ct, snapshot.Endpoints.Read.Role);
                    if (steady == "Ready" && !snapshot.Endpoints.Read.Converged)
                        return await Finish("Progressing", nameof(ReadRouteReason.AwaitingReadEndpoint),
                            $"Waiting for a verified Ready endpoint on {target.Names.Read}", 1);
                    if (steady == "Ready" && !snapshot.Endpoints.ClientPublished)
                        return await Finish("Progressing", target.Names.IsCluster ? "AwaitingClientEndpoint" : "AwaitingPrimaryEndpoint",
                            $"Waiting for verified publication on {target.Names.Client}", 1);
                    if (steady == "Ready" && resource is ValkeyCluster { Status: { } current } root &&
                        snapshot.Cluster is { } topology && !Active(op) &&
                        ColdRestartInventory.Freeze(root, topology) is { } frozen &&
                        (current.ColdBaseline == null ||
                            ColdRestartInventory.Fingerprint(current.ColdBaseline) != ColdRestartInventory.Fingerprint(frozen)))
                    {
                        current.ColdBaseline = frozen;
                        current.ColdRestart = new()
                        {
                            Fingerprint = ColdRestartInventory.Fingerprint(frozen),
                            ConsumedId = current.ColdRestart?.ConsumedId
                        };
                        await client.Status().UpdateAsync(root, cancellationToken: ct);
                        return ReconcileResult.RequeueNow();
                    }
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
            is not ShardRecommendation.Scale(var count) || count == spec.Shards || !spec.FitsMemberLimit(count)) return false;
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
