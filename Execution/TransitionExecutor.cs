using System.Net;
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
                var projector = new WorkloadProjector(state.Client, snapshot.Target);
                foreach (SyncRoleLabelStep label in plan.Steps)
                    await projector.SyncMemberRoleLabelAsync(label.Member, ct, label.Serving, label.Expectations.SingleOrDefault()?.PodUid);
                return ExecutionStatus.Succeeded;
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
        var changes = EndpointProjection.Plan(snapshot.Cluster, snapshot.Sentinel);
        if (changes.Count == 0) return Task.FromResult(ExecutionStatus.Succeeded);
        return state.RunAsync(snapshot, async cursor =>
        {
            if (!await cursor.IsCurrentAsync(ct)) return ExecutionStatus.PreconditionFailed;
            var projector = new WorkloadProjector(state.Client, snapshot.Target);
            foreach (var step in changes)
                await projector.SyncMemberRoleLabelAsync(step.Member, ct, step.Serving, step.Expectations.Single().PodUid);
            return ExecutionStatus.Succeeded;
        }, ct);
    }

    // Only DP5 can prove an in-flight action converged. A deadline never grants permission to replay.
    public Task<ExecutionStatus> VerifyAsync(ExecutionSnapshot snapshot, PlanningPolicyContext policy, CancellationToken ct) =>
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
            if (AwaitingProof(snapshot, policy)) return ExecutionStatus.AwaitingObservation;
            var done = op.DeepCopy();
            done.Phase = Succeeded;
            await cursor.SaveAsync(done, ct);
            return ExecutionStatus.Succeeded;
        }, ct);

    private bool AwaitingProof(ExecutionSnapshot snapshot, PlanningPolicyContext policy) =>
        snapshot.Plan(state.Now, policy with
        {
            DispatchedStep = state.TryGetDispatchedStep(snapshot.Target.Uid, snapshot.Operation)
        }) is PlanDecision.Blocked
        {
            Kind: PlanBlockKind.DispatchedOperationInFlight or PlanBlockKind.VerificationTimedOut
        };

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
            catch (KubeApiException e) when (op.Kind == "ConfigSync" && cursor.MutationStarted &&
                step is EnsureMemberStep ensure && IsPinnedRecreation(snapshot.Target, ensure) &&
                e.StatusCode is HttpStatusCode.BadRequest or HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden
                    or HttpStatusCode.UnprocessableEntity or HttpStatusCode.TooManyRequests)
            {
                // RecreatePodAsync only writes the Pod POST. A definitive rejection
                // permits a fresh plan and PVC check. Lost responses stay dispatched.
                cursor.MutationStarted = false;
                error = e;
                result = ExecutionStatus.Failed;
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
            if (rejected) await cursor.SaveRejectionAsync(op);
            else await cursor.SaveAsync(op, ct);
            return result;
        }
        throw new InvalidOperationException("Empty transition plan");
    }

    private static void RecordEvidence(ValkeyOperationRecord op, TransitionStep step)
    {
        switch (step)
        {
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

    private static bool IsPinnedRecreation(WorkloadTarget target, EnsureMemberStep step) =>
        target.Names.IsCluster && step.Member is { Tier: MemberTier.Core, ExpectedNativeId: not null } &&
        step.ColdRestore == null;

    private async Task<ExecutionStatus> RunStepAsync(Cursor cursor, ExecutionSnapshot snapshot, TransitionStep step,
        InternalCredentialBundle credentials, IReadOnlyList<ApplicationUser> users, CancellationToken ct)
    {
        var t = snapshot.Target;
        var projector = new WorkloadProjector(state.Client, t) { BeforeWrite = () => cursor.MutationStarted = true };
        switch (step)
        {
            case ProjectInfrastructureStep s:
                await projector.ApplyInfrastructureAsync(s.ActiveShardIds, ct);
                break;
            case ProjectFilesStep s:
                await projector.ApplyFilesAsync(credentials, users, s.InitialSentinelPrimaryIp, ct);
                break;
            case EnsureMemberStep s:
                if (IsPinnedRecreation(t, s))
                {
                    var expected = s.Expectations.SingleOrDefault(e => e.Member == t.Names.Pod(s.Member));
                    if (expected?.PvcUid == null || !await projector.RecreatePodAsync(s.Member, credentials,
                        expected.PvcUid, apiReader ?? state.Client, ct)) return ExecutionStatus.PreconditionFailed;
                    break;
                }
                await projector.ApplyMemberAsync(s.Member, credentials, ct, s.ColdRestore);
                break;
            case SyncRoleLabelStep s:
                await projector.SyncMemberRoleLabelAsync(s.Member, ct, s.Serving, s.Expectations.SingleOrDefault()?.PodUid);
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
