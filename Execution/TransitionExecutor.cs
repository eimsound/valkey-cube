using ControllerRuntime.Client;
using KubeMachinery.Meta;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using static ValkeyCube.Api.V1alpha1.ValkeyOperationPhases;
using Cursor = ValkeyCube.Execution.OperationStateMachine.Cursor;

namespace ValkeyCube.Execution;

public sealed partial class TransitionExecutor(OperationStateMachine state, IValkeyExecutionTransport transport,
    TimeSpan? stepTimeout = null, IReader? apiReader = null)
{
    internal OperationStateMachine State => state;

    internal async Task MeetColdPeersAsync(WorkloadTarget target, ObservedMember source, ObservedMember peer,
        InternalCredentialBundle credentials, CancellationToken ct)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(stepTimeout ?? TimeSpan.FromSeconds(10));
        var reader = apiReader ?? state.Client;
        async Task<bool> Current(ObservedMember member, IValkeyExecutionSession session)
        {
            var pod = await reader.GetAsync<k8s.Models.V1Pod>(new(target.Namespace, member.Name), timeout.Token);
            var pvc = await reader.GetAsync<k8s.Models.V1PersistentVolumeClaim>(new(target.Namespace, member.PvcName), timeout.Token);
            return pod.Metadata.Uid == member.PodUid && pod.Metadata.DeletionTimestamp == null &&
                pod.Status?.PodIP == member.PodAddress && pvc.Metadata.Uid == member.PvcUid &&
                pvc.Metadata.DeletionTimestamp == null && pvc.Status?.Phase == "Bound" &&
                await session.RunIdAsync() == member.Live?.RunId && await session.ClusterMyIdAsync() == member.Live.NativeId;
        }
        using var from = await transport.ConnectAsync(target, source, credentials, timeout.Token);
        using var to = await transport.ConnectAsync(target, peer, credentials, timeout.Token);
        if (await Current(source, from) && await Current(peer, to))
            await from.ClusterMeetAsync(peer.PodIp!.ToString(), ValkeyConfigRenderer.DataPort);
    }
    internal DateTime Deadline => (state.Now + (stepTimeout ?? TimeSpan.FromMinutes(5))).UtcDateTime;
    internal bool AclExpired(ValkeyOperationRecord operation) =>
        operation.DeadlineAt == null || operation.DeadlineAt <= state.Now.UtcDateTime;

    public async Task<ExecutionStatus> ExecuteAsync(ExecutionSnapshot snapshot, TransitionPlan plan,
        InternalCredentialBundle credentials, IReadOnlyList<ApplicationUser> users, CancellationToken ct) =>
        (await ExecuteWithDetailsAsync(snapshot, plan, credentials, users, ct)).Status;

    internal async Task<(ExecutionStatus Status, ValkeyOperationRecord? Rejection, TimeSpan RetryAfter)>
        ExecuteWithDetailsAsync(ExecutionSnapshot snapshot, TransitionPlan plan, InternalCredentialBundle credentials,
            IReadOnlyList<ApplicationUser> users, CancellationToken ct)
    {
        // Watch events bypass the requested requeue delay. Check the durable failure
        // before even the first projection or checkpoint in a multi-step plan.
        if (OperationStateMachine.PreviousFailure(snapshot, plan) is { } previous)
        {
            var remaining = state.RetryAfter(previous);
            if (remaining > TimeSpan.Zero) return (ExecutionStatus.Blocked, previous, remaining);
        }

        ValkeyOperationRecord? rejection = null;
        var status = await state.RunAsync(snapshot, async cursor =>
        {
            if (plan.OperationKind is "Restore" or "BackupBarrier") return ExecutionStatus.Blocked;
            if ((cursor.Active is null or { Kind: "BackupBarrier" }) && plan.Steps.All(s => s is SyncRoleLabelStep))
            {
                if (plan.Steps.SelectMany(s => s.Expectations).Any(e => !Matches(snapshot, e)) ||
                    !await cursor.IsCurrentAsync(ct)) return ExecutionStatus.PreconditionFailed;
                return await ApplyEndpointsAsync(snapshot, plan.Steps.Cast<SyncRoleLabelStep>(), ct);
            }
            if (cursor.Active is { Phase: not (Blocked or Preparing) } or { RequestUid: not null })
                return ExecutionStatus.Blocked;
            var result = await DispatchAsync(cursor, snapshot, plan, credentials, users, ct);
            rejection = cursor.Rejection;
            return result;
        }, ct);
        return (status, rejection, rejection == null ? TimeSpan.Zero : state.RetryAfter(rejection));
    }

    // Declarative endpoint updates never acquire or replace an operation checkpoint.
    internal Task<ExecutionStatus> ProjectEndpointsAsync(ExecutionSnapshot snapshot, CancellationToken ct)
    {
        var changes = snapshot.Endpoints.Changes;
        if (changes.Count == 0) return Task.FromResult(ExecutionStatus.Succeeded);
        return state.RunAsync(snapshot, async cursor =>
        {
            if (!await cursor.IsCurrentAsync(ct)) return ExecutionStatus.PreconditionFailed;
            return await ApplyEndpointsAsync(snapshot, changes, ct);
        }, ct);
    }

    private async Task<ExecutionStatus> ApplyEndpointsAsync(ExecutionSnapshot snapshot,
        IEnumerable<SyncRoleLabelStep> changes, CancellationToken ct)
    {
        var projector = new WorkloadProjector(state.Client, snapshot.Target);
        bool stale = false;
        foreach (var step in changes)
        {
            var expected = step.Expectations.Single();
            // A role change also withdraws the previous route. If another Pod
            // changed identity, perform just that withdrawal and defer the grant.
            if (stale && step.Serving && !snapshot.Members[expected.Member].Serving) continue;
            try
            {
                if (!await projector.TrySyncMemberRoleLabelAsync(step.Member, ct, step.Serving && !stale, expected.PodUid))
                    stale = true;
            }
            catch (Exception e) when (KubeErrorHelper.IsNotFound(e) || KubeErrorHelper.IsConflict(e))
            {
                // Other stale endpoints still need withdrawing. No more grants until a fresh observation.
                stale = true;
            }
        }
        return stale ? ExecutionStatus.PreconditionFailed : ExecutionStatus.Succeeded;
    }

    // Only DP5 can prove an in-flight action converged. A deadline never grants permission to replay.
    public Task<ExecutionStatus> VerifyAsync(ExecutionSnapshot snapshot, PlanningPolicyContext policy, CancellationToken ct) =>
        ResumeOrVerifyAsync(snapshot, policy, null, ct);

    internal Task<ExecutionStatus> ResumeOrVerifyAsync(ExecutionSnapshot snapshot, PlanningPolicyContext policy,
        InternalCredentialBundle? credentials, CancellationToken ct) =>
        state.RunAsync(snapshot, async cursor =>
        {
            if (cursor.Active is { Kind: "AclSync", RequestUid: not null } acl && AclExpired(acl))
            {
                var expired = acl.DeepCopy();
                expired.Phase = Failed;
                expired.Message = "ACL sync expired";
                await cursor.SaveAsync(expired, ct);
                return ExecutionStatus.Succeeded;
            }
            if (cursor.Active is { RequestUid: null, Phase: Blocked } blocked)
            {
                if (snapshot.Plan(state.Now, policy) is not PlanDecision.NoOp) return ExecutionStatus.Blocked;
                var superseded = blocked.DeepCopy();
                superseded.Phase = Succeeded;
                superseded.Message = "Superseded; desired topology converged";
                await cursor.SaveAsync(superseded, ct);
                return ExecutionStatus.Succeeded;
            }
            if (cursor.Active is not { RequestUid: null, Phase: Dispatched or Verifying or Preparing } op) return ExecutionStatus.Blocked;
            if (op.Phase == Preparing)
            {
                // Interrupted SSA is safe to replan even after the in-memory step cache is lost.
                var interrupted = op.DeepCopy();
                interrupted.Phase = Failed;
                interrupted.Message = "Projection interrupted, replan";
                await cursor.SaveAsync(interrupted, ct);
                return ExecutionStatus.PreconditionFailed;
            }
            var decision = snapshot.Plan(state.Now, policy with
            {
                DispatchedStep = state.TryGetDispatchedStep(snapshot.Target.Uid, op)
            });
            if (decision is PlanDecision.Blocked
                { Kind: PlanBlockKind.DispatchedOperationInFlight or PlanBlockKind.VerificationTimedOut })
                return ExecutionStatus.AwaitingObservation;
            if (decision is PlanDecision.PersistReplicaConfig persist)
            {
                if (credentials == null) return ExecutionStatus.AwaitingObservation;
                var result = await PersistReplicaConfigAsync(cursor, snapshot, persist.Attachment, credentials, ct);
                if (result != ExecutionStatus.Succeeded) return result;
            }
            var done = op.DeepCopy();
            done.Phase = Succeeded;
            await cursor.SaveAsync(done, ct);
            return ExecutionStatus.Succeeded;
        }, ct);

    private static bool Matches(ExecutionSnapshot snapshot, MemberExpectation e) =>
        snapshot.Members.TryGetValue(e.Member, out var m) &&
        (m.Live?.NativeId ?? m.RecordedNativeId) == e.NativeId && m.Live?.RunId == e.RunId &&
        m.PodUid == e.PodUid && m.PodIp?.ToString() == e.NumericAddress && m.PvcUid == e.PvcUid;

    internal async Task<ExecutionStatus> DispatchAsync(Cursor cursor, ExecutionSnapshot snapshot, TransitionPlan plan,
        InternalCredentialBundle credentials, IReadOnlyList<ApplicationUser> users, CancellationToken ct)
    {
        if (plan.Steps.SelectMany(s => s.Expectations).Any(e => !Matches(snapshot, e)))
            return ExecutionStatus.PreconditionFailed;
        var restore = cursor.Active?.Kind == "Restore";
        var operation = restore ? cursor.Active! : cursor.Start(plan.OperationKind);
        for (int index = 0; index < plan.Steps.Count; index++)
        {
            var step = plan.Steps[index];
            var op = new ValkeyOperationRecord
            {
                Id = operation.Id,
                Kind = operation.Kind,
                TargetUid = operation.TargetUid,
                RequestUid = operation.RequestUid,
                StartedAt = operation.StartedAt,
                CurrentStepId = step.StepId,
                PlanDigest = plan.PlanDigest,
                Phase = step is ProjectFilesStep or ProjectInfrastructureStep ? Preparing : Dispatched,
                DeadlineAt = Deadline
            };
            RecordEvidence(op, step);
            cursor.MutationStarted = false;
            await cursor.SaveAsync(op, ct);
            state.Remember(op, step);
            ExecutionStatus result;
            Exception? error = null;
            try
            {
                result = await RunStepAsync(cursor, snapshot, step, credentials, users, ct);
            }
            catch (Resp3ServerException e)
            {
                error = e;
                result = ExecutionStatus.Failed;
            }
            catch (PodCreationRejectedException e) when (step is EnsureMemberStep ensure && !restore)
            {
                // A completed PVC projection is idempotent. Only the rejected
                // Pod POST needs a new observation and a retry.
                cursor.MutationStarted = false;
                op.TargetMember = snapshot.Target.Names.Pod(ensure.Member);
                error = e;
                result = ExecutionStatus.Failed;
            }
            catch (KubeApiException) when (step is EnsureMemberStep && cursor.MutationStarted)
            {
                return ExecutionStatus.AmbiguousOutcomeAwaitingObservation;
            }
            catch (Exception e) when (!cursor.MutationStarted && OperationStateMachine.IsTransportFailure(e))
            {
                error = e;
                result = ExecutionStatus.PreconditionFailed;
            }

            if (result == ExecutionStatus.Succeeded && index + 1 < plan.Steps.Count) continue;
            bool rejected = result is ExecutionStatus.PreconditionFailed or ExecutionStatus.BlockedByDisruptionBudget or ExecutionStatus.Failed;
            if (rejected && cursor.MutationStarted) return ExecutionStatus.AmbiguousOutcomeAwaitingObservation;
            op.Phase = result switch
            {
                ExecutionStatus.AwaitingObservation => Verifying,
                _ when restore => Preparing,
                ExecutionStatus.Succeeded => Succeeded,
                ExecutionStatus.BlockedByDisruptionBudget => Blocked,
                _ => Failed
            };
            op.Message = rejected ? TransitionFailure.Describe(step, result, error) : result.ToString();
            if (op.Phase == Failed)
            {
                var previous = OperationStateMachine.PreviousFailure(snapshot, plan);
                op.RequestGeneration = snapshot.Generation;
                op.Attempt = previous is { Attempt: int attempt } && previous.CurrentStepId == op.CurrentStepId
                    ? Math.Min(attempt, int.MaxValue - 1) + 1 : 1;
            }
            if (rejected) await cursor.SaveRejectionAsync(op, apiReader);
            else await cursor.SaveAsync(op, ct);
            return result;
        }
        throw new InvalidOperationException("Empty transition plan");
    }

    private static void RecordEvidence(ValkeyOperationRecord op, TransitionStep step)
    {
        switch (step)
        {
            case EvictMemberPodStep { PvcTransition: PvcLifecycleTransition.WhenReplaced } eviction:
                op.SourceMember = eviction.MemberName;
                break;
            case ReplicaOfStep { RewriteConfig: true } r:
                op.TargetMember = r.ReplicaMember;
                break;
            case ControlledClusterFailoverStep f:
                (op.SourceMember, op.SourceNativeId, op.TargetMember, op.TargetNativeId, op.ExpectedEpoch) =
                    (f.CurrentPrimaryMember, f.ExpectedPrimaryNativeId, f.TargetReplicaMember, f.ExpectedTargetNativeId, f.ExpectedEpoch);
                break;
            case ControlledSentinelFailoverStep f:
                op.SourceMember = f.CurrentPrimaryMember;
                break;
            case ClusterMigrateSlotsStep m:
                (op.SourceMember, op.SourceNativeId, op.TargetMember, op.TargetNativeId, op.ExpectedEpoch) =
                    (m.SourcePrimaryMember, m.ExpectedSourceNativeId, m.TargetPrimaryMember, m.ExpectedTargetNativeId, m.ExpectedEpoch);
                op.SlotRanges = m.SlotRanges.Select(r => $"{r.Start}-{r.End}").ToList();
                break;
            case ClusterAddSlotsRangeStep a:
                (op.TargetMember, op.TargetNativeId) = (a.TargetMember, a.ExpectedTargetNativeId);
                op.SlotRanges = a.SlotRanges.Select(r => $"{r.Start}-{r.End}").ToList();
                break;
        }
    }

    private async Task<ExecutionStatus> EnsureMemberAsync(Cursor cursor, ExecutionSnapshot snapshot,
        WorkloadProjector projector, EnsureMemberStep step, InternalCredentialBundle credentials, CancellationToken ct)
    {
        var names = snapshot.Target.Names;
        var member = step.Member;
        var name = names.Pod(member);
        var seen = snapshot.Members.GetValueOrDefault(name);
        var reader = apiReader ?? state.Client;
        bool returning = names.IsCluster
            ? member is { Tier: MemberTier.Core, ExpectedNativeId: not null }
            : seen?.Incarnation == member.Incarnation && (seen.RecordedPvcUid ?? seen.PvcUid) != null;
        if (step.ColdRestore != null || !returning)
        {
            await projector.ApplyMemberAsync(member, credentials, ct, step.ColdRestore);
            return ExecutionStatus.Succeeded;
        }

        // Voter steps can lack an expectation. Pin those to the same observation
        // that supplied the target CAS, just like the data member expectations.
        if (seen is not
            {
                PodPresence: ObjectPresence.Missing, PodUid: null, PvcPresence: ObjectPresence.Present,
                PvcUid: { Length: > 0 } uid
            } ||
            seen.PvcName != names.Pvc(member) || seen.RecordedPvcUid != null && seen.RecordedPvcUid != uid ||
            names.IsCluster && !step.Expectations.Any(e => e.Member == name && e.PvcUid == uid) ||
            !await cursor.IsCurrentAsync(ct, reader))
            return ExecutionStatus.PreconditionFailed;

        // A new claim may need its first consumer before it can bind.
        bool requireBound = names.IsCluster || seen.PvcBound || snapshot.PreviouslyStarted(seen);
        return await projector.RecreatePodAsync(member, credentials, uid, requireBound, reader, ct)
            ? ExecutionStatus.Succeeded : ExecutionStatus.PreconditionFailed;
    }

    private async Task<ExecutionStatus> RunStepAsync(Cursor cursor, ExecutionSnapshot snapshot, TransitionStep step,
        InternalCredentialBundle credentials, IReadOnlyList<ApplicationUser> users, CancellationToken ct)
    {
        var t = snapshot.Target;
        var projector = new WorkloadProjector(state.Client, t) { BeforeWrite = () => cursor.MutationStarted = true };
        switch (step)
        {
            case ProjectInfrastructureStep s:
                await projector.ApplyInfrastructureAsync(s.ActiveShardIds, ct, s.ReadRole);
                break;
            case ProjectFilesStep s:
                await projector.ApplyFilesAsync(credentials, users, s.InitialSentinelPrimaryIp, ct);
                break;
            case EnsureMemberStep s:
                return await EnsureMemberAsync(cursor, snapshot, projector, s, credentials, ct);
            case SyncRoleLabelStep s:
                if (!await projector.TrySyncMemberRoleLabelAsync(s.Member, ct, s.Serving, s.Expectations.SingleOrDefault()?.PodUid))
                    return ExecutionStatus.PreconditionFailed;
                break;
            case DeleteReplacedPvcStep s:
                var old = snapshot.Members.Values.SingleOrDefault(m => m.PvcName == s.PvcName);
                if (old == null || old.PvcUid != s.ExpectedPvcUid ||
                    t.Storage(old.Tier).RetentionPolicy.WhenReplaced != ValkeyRetentionPolicies.Delete)
                    return ExecutionStatus.PreconditionFailed;
                cursor.MutationStarted = true;
                var cleanup = await PvcRetentionGuard.DeletePvcIfPolicyAllowsAsync(state.Client, t.Namespace,
                    s.PvcName, s.ExpectedPvcUid, t.Storage(old.Tier).RetentionPolicy, PvcCleanupReason.Replaced, ct);
                cursor.MutationStarted = cleanup == PvcCleanupResult.Deleted;
                if (cleanup is PvcCleanupResult.UidMismatch or PvcCleanupResult.Retained) return ExecutionStatus.PreconditionFailed;
                break;
            case EvictMemberPodStep s:
                if (!snapshot.Members.TryGetValue(s.MemberName, out var m) || m.PodUid != s.ExpectedPodUid ||
                    s.PvcTransition != null && (m.PvcName != s.PvcName || (m.PvcUid ?? m.RecordedPvcUid) != s.ExpectedPvcUid))
                    return ExecutionStatus.PreconditionFailed;
                cursor.MutationStarted = true;
                var result = await EvictionHelper.EvictPodAsync(state.Client, t.Namespace, s.MemberName, s.ExpectedPodUid, ct);
                cursor.MutationStarted = result == EvictionResult.Evicted;
                if (result == EvictionResult.BlockedByPdb) return ExecutionStatus.BlockedByDisruptionBudget;
                if (result == EvictionResult.UidMismatch) return ExecutionStatus.PreconditionFailed;
                if (s.PvcTransition is { } transition && s.ExpectedPvcUid != null)
                {
                    var reason = transition == PvcLifecycleTransition.WhenScaled ? PvcCleanupReason.Scaled : PvcCleanupReason.Replaced;
                    cursor.MutationStarted = true;
                    var pvc = await PvcRetentionGuard.DeletePvcIfPolicyAllowsAsync(state.Client, t.Namespace, s.PvcName,
                        s.ExpectedPvcUid, t.Storage(m.Tier).RetentionPolicy, reason, ct);
                    cursor.MutationStarted = result == EvictionResult.Evicted || pvc == PvcCleanupResult.Deleted;
                    if (pvc == PvcCleanupResult.UidMismatch) return ExecutionStatus.PreconditionFailed;
                }
                return ExecutionStatus.AwaitingObservation;
            default:
                return await RunWireAsync(cursor, snapshot, step, credentials, ct);
        }
        return ExecutionStatus.Succeeded;
    }
}
