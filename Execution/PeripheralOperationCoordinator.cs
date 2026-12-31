using System.Collections.Immutable;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using static ValkeyCube.Api.V1alpha1.ValkeyOperationPhases;

namespace ValkeyCube.Execution;

internal sealed record AclDisconnect(string Member, string Username, long Killed, bool ConfirmedAbsent, DateTimeOffset At);

public enum AclSyncMode { Reload, DisconnectOnly, DisconnectDeletedOnly }

public sealed record AclSyncResult(ExecutionStatus Status, IReadOnlyList<string> Applied, IReadOnlyList<string> Failed)
{
    internal string? OperationId { get; init; }
    internal IReadOnlyList<AclDisconnect> Disconnects { get; init; } = [];
}

public sealed partial class PeripheralOperationCoordinator(TransitionExecutor executor,
    string clusterDomain = WorkloadNaming.DefaultClusterDomain)
{
    internal ObservationOptions ObservationOptions { get; } = new() { ClusterDomain = clusterDomain };
    private OperationStateMachine State => executor.State;

    public Task<ExecutionStatus> AcquireRestoreBarrierAsync(ExecutionSnapshot snapshot, string restoreUid, CancellationToken ct) =>
        State.RunAsync(snapshot, async cursor =>
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(restoreUid);
            if (snapshot.CompletedRestoreUid is { } done)
                return done == restoreUid ? ExecutionStatus.Succeeded : ExecutionStatus.PreconditionFailed;
            if (cursor.Active is { } op)
                return op.Kind == "Restore" && op.RequestUid == restoreUid && await cursor.IsCurrentAsync(ct)
                    ? ExecutionStatus.Succeeded : ExecutionStatus.Blocked;
            var barrier = cursor.Start("Restore", restoreUid);
            barrier.Phase = Preparing;
            await cursor.SaveAsync(barrier, ct);
            return ExecutionStatus.Succeeded;
        }, ct);

    public Task<ExecutionStatus> AbortRestoreBarrierAsync(ExecutionSnapshot snapshot, string restoreUid, string reason,
        CancellationToken ct) => State.RunAsync(snapshot, async cursor =>
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(restoreUid);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        if (cursor.Active is not { Kind: "Restore" } active || active.RequestUid != restoreUid)
            return ExecutionStatus.PreconditionFailed;
        var aborted = active.DeepCopy();
        aborted.Phase = Failed;
        aborted.Message = reason.Length <= 512 ? reason : reason[..512];
        await cursor.SaveAsync(aborted, ct);
        return ExecutionStatus.Succeeded;
    }, ct);

    /// <summary>Recompute DP5's diff on the current observation. A successful write still needs a later observation.</summary>
    public Task<ExecutionStatus> VerifyColdRestoreDiffAndCompleteAsync(ExecutionSnapshot snapshot, ColdRestoreInput input,
        InternalCredentialBundle credentials, IReadOnlyList<ApplicationUser> users, CancellationToken ct) =>
        State.RunAsync(snapshot, async cursor =>
        {
            if (input.RestoreUid == null) return ExecutionStatus.PreconditionFailed;
            if (snapshot.CompletedRestoreUid == input.RestoreUid) return ExecutionStatus.Succeeded;
            if (cursor.Active is not { Kind: "Restore" } active || active.RequestUid != input.RestoreUid ||
                (snapshot.Target.Cluster?.Bootstrap ?? snapshot.Target.Sentinel?.Bootstrap)?.RestoreName != input.RestoreName)
                return ExecutionStatus.PreconditionFailed;
            var policy = new PlanningPolicyContext
            {
                ActiveRestoreBarrierUid = input.RestoreUid,
                ColdRestore = input,
                DispatchedStep = State.TryGetDispatchedStep(snapshot.Target.Uid, active)
            };
            var decision = snapshot.Plan(State.Now, policy);
            if (decision is PlanDecision.Execute { Plan.OperationKind: "Restore" } next)
            {
                var result = await executor.DispatchAsync(cursor, snapshot, next.Plan, credentials, users, ct);
                return result == ExecutionStatus.Succeeded ? ExecutionStatus.AwaitingObservation : result;
            }
            if (decision is PlanDecision.Blocked { Kind: PlanBlockKind.AwaitingPodReadiness } or PlanDecision.PersistReplicaConfig &&
                active.Phase is Dispatched or Verifying)
            {
                if (decision is PlanDecision.PersistReplicaConfig persist)
                {
                    var result = await executor.PersistReplicaConfigAsync(cursor, snapshot, persist.Attachment, credentials, ct);
                    if (result != ExecutionStatus.Succeeded) return result;
                }
                var waiting = active.DeepCopy();
                waiting.Phase = Preparing;
                waiting.CurrentStepId = null;
                waiting.TargetMember = null;
                waiting.DeadlineAt = null;
                await cursor.SaveAsync(waiting, ct);
                return ExecutionStatus.Blocked;
            }
            if (decision is not PlanDecision.NoOp || Fingerprint(snapshot) == null)
                return ExecutionStatus.Blocked;
            var done = active.DeepCopy();
            done.Phase = Succeeded;
            await cursor.SaveAsync(done, ct, input.RestoreUid);
            return ExecutionStatus.Succeeded;
        }, ct);

    public async Task<AclSyncResult> ExecuteAclUserSyncAsync(ExecutionSnapshot snapshot, string requestId,
        InternalCredentialBundle credentials, IReadOnlyList<ApplicationUser> users, IReadOnlyList<ValkeyUserSpec> revoked,
        CancellationToken ct, AclSyncMode mode = AclSyncMode.Reload)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(requestId);
        string? operationId = null;
        var disconnects = ImmutableArray.CreateBuilder<AclDisconnect>();
        var applied = ImmutableArray.CreateBuilder<string>();
        var failed = ImmutableArray.CreateBuilder<string>();
        var status = await State.RunAsync(snapshot, async cursor =>
        {
            var data = snapshot.Cluster is { } cluster
                ? cluster.Shards.SelectMany(s => s.Members).Concat(cluster.Readers)
                : snapshot.Sentinel!.Core.Concat(snapshot.Sentinel.Readers);
            var members = data.Where(m => !m.PodTerminating).OrderBy(m => m.Name, StringComparer.Ordinal).ToArray();
            if (cursor.Active is { } active)
            {
                if (active is not { Kind: "AclSync", RequestUid: not null }) return ExecutionStatus.Blocked;
                bool converged = members.Length > 0 && members.All(m => m.Live?.AclDrifted == false);
                if (active.RequestUid != requestId && !executor.AclExpired(active) && !converged)
                    return ExecutionStatus.Blocked;
            }
            var disabled = users.Where(u => !u.Spec.Enabled).Select(u => u.Spec);
            var disconnect = (mode == AclSyncMode.DisconnectDeletedOnly ? revoked : revoked.Concat(disabled))
                .Where(u => u.DisconnectOnRevoke).DistinctBy(u => u.Username).ToArray();
            if (disconnect.Any(u => ValkeyAclPolicy.GetValidationError(u) != null)) return ExecutionStatus.PreconditionFailed;
            // A fresh match covers both the projected Secret and the live ACL,
            // even after partial failure or a topology-owned reload. It cannot
            // attest to a disconnect, so revocations still visit every member.
            bool skipMatching = members.Any(m => m.Live?.AclDrifted == true) ||
                revoked.Count == 0 && disconnect.Length == 0 &&
                snapshot.Operation is { Kind: "AclSync" } previous &&
                previous.TargetUid == snapshot.Target.Uid && previous.RequestUid == requestId;
            var op = cursor.Start("AclSync", requestId);
            operationId = op.Id;
            op.DeadlineAt = executor.Deadline;
            await cursor.SaveAsync(op, ct);
            if (mode == AclSyncMode.Reload)
            {
                var primary = snapshot.Sentinel?.ConsensusPrimaryMember as Observation<string>.Known;
                var address = primary == null ? null : snapshot.Members.GetValueOrDefault(primary.Value)?.PodIp;
                var projector = new WorkloadProjector(State.Client, snapshot.Target) { BeforeWrite = () => cursor.MutationStarted = true };
                await projector.ApplyFilesAsync(credentials, users, address, ct);
            }
            foreach (var member in members)
            {
                bool load = mode == AclSyncMode.Reload && (!skipMatching || member.Live?.AclDrifted != false);
                if (!load && disconnect.Length == 0)
                {
                    applied.Add(member.Name);
                    continue;
                }
                bool sending = false;
                try
                {
                    using var session = await executor.VerifiedSessionAsync(snapshot, member, null, credentials, ct);
                    if (session == null) { failed.Add(member.Name); continue; }
                    cursor.MutationStarted = sending = true;
                    if (load) await session.AclLoadAsync();
                    foreach (var user in disconnect)
                    {
                        var name = user.Username;
                        try
                        {
                            var killed = await session.ClientKillUserAsync(name);
                            disconnects.Add(new(member.Name, name, killed, false, State.Now));
                        }
                        catch (Resp3ServerException error) when (error.IsNoSuchUser(name) &&
                            revoked.Any(r => r.Username == name) && !users.Any(u => u.Spec.Username == name))
                        {
                            // LOAD can remove the account before KILL. Prove both facts
                            // on this same identity-checked connection, only for deletion.
                            if (await session.AclGetUserAsync(name) != null || await session.ClientHasUserAsync(name))
                                throw;
                            disconnects.Add(new(member.Name, name, 0, true, State.Now));
                        }
                    }
                    applied.Add(member.Name);
                }
                catch (Exception e) when (e is Resp3ServerException ||
                    !sending && !ct.IsCancellationRequested && OperationStateMachine.IsTransportFailure(e))
                {
                    failed.Add(member.Name);
                }
            }
            op.Phase = failed.Count == 0 && applied.Count > 0 ? Succeeded : Failed;
            await cursor.SaveAsync(op, ct);
            return op.Phase == Succeeded ? ExecutionStatus.Succeeded : ExecutionStatus.Failed;
        }, ct);
        return new(status, applied.ToImmutable(), failed.ToImmutable()) { OperationId = operationId, Disconnects = disconnects.ToImmutable() };
    }
}
