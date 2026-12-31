using ControllerRuntime.Client;
using KubeMachinery.Meta;
using KubeMachinery.Schema;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;
using static ValkeyCube.Api.V1alpha1.ValkeyOperationPhases;

[assembly: System.Runtime.CompilerServices.InternalsVisibleTo("ValkeyCube.Tests")]

namespace ValkeyCube.Execution;

public enum ExecutionStatus
{
    Succeeded, AwaitingObservation, Blocked, PreconditionFailed, BlockedByDisruptionBudget,
    AmbiguousOutcomeAwaitingObservation, Failed
}

/// <summary>Pair DP4's observation with the exact root read for that pass. Never refresh just the version.</summary>
public sealed class ExecutionSnapshot
{
    public WorkloadTarget Target { get; }
    internal string Version { get; }
    internal long? Generation { get; }
    internal ValkeyOperationRecord? Operation => ClusterStatus?.Operation ?? SentinelStatus?.Operation;

    // Include the pre-upgrade checkpoint before another writer replaces operation.
    // Request-owned operations (including ValkeyUser's AclSync) never contribute retries.
    internal IEnumerable<ValkeyOperationRecord> TopologyRetries =>
        (ClusterStatus?.TopologyRetries ?? SentinelStatus?.TopologyRetries ?? [])
            .Prepend(Operation)
            .OfType<ValkeyOperationRecord>()
            .Where(IsTopologyFailure)
            .DistinctBy(op => op.Kind);

    internal bool IsTopologyFailure(ValkeyOperationRecord op) =>
        op is
        {
            Phase: Failed, RequestUid: null, Kind: not null, Attempt: > 0, UpdatedAt: not null,
            CurrentStepId: not null, PlanDigest: not null
        } &&
        op.TargetUid == Target.Uid && op.RequestGeneration == Generation;

    internal string? CompletedRestoreUid => ClusterStatus?.CompletedRestoreUid ?? SentinelStatus?.CompletedRestoreUid;
    internal ObservedClusterTopology? Cluster { get; }
    internal ObservedSentinelTopology? Sentinel { get; }
    private ValkeyClusterStatus? ClusterStatus { get; }
    private ValkeySentinelStatus? SentinelStatus { get; }
    internal IReadOnlyDictionary<string, ObservedMember> Members { get; }

    internal EndpointProjection Endpoints { get; }

    internal bool PreviouslyStarted(ObservedMember member) =>
        (ClusterStatus?.Members ?? SentinelStatus?.Members)?.Any(m => m.Name == member.Name &&
            m.Incarnation == member.Incarnation && (m.PodUid != null || m.ObservedRole != null)) == true;

    public ExecutionSnapshot(ValkeyCluster live, ObservedClusterTopology observed)
    {
        Target = new(live.DeepCopy());
        Version = live.Metadata.ResourceVersion;
        Generation = live.Metadata.Generation;
        ClusterStatus = live.Status?.DeepCopy();
        Cluster = observed;
        Endpoints = EndpointProjection.Plan(Cluster, Sentinel, Target.Cluster!.DesiredReaders());
        Members = observed.Shards.SelectMany(s => s.Members).Concat(observed.Readers).Concat(observed.Orphans)
            .ToDictionary(m => m.Name);
    }

    public ExecutionSnapshot(ValkeySentinel live, ObservedSentinelTopology observed)
    {
        Target = new(live.DeepCopy());
        Version = live.Metadata.ResourceVersion;
        Generation = live.Metadata.Generation;
        SentinelStatus = live.Status?.DeepCopy();
        Sentinel = observed;
        Endpoints = EndpointProjection.Plan(Cluster, Sentinel, Target.Sentinel!.ReadReplicas);
        Members = observed.Core.Concat(observed.Readers).Concat(observed.Voters).Concat(observed.Orphans)
            .ToDictionary(m => m.Name);
    }

    internal bool IsUnattached(ObservedMember member) =>
        member.Live?.PrimaryEndpoint == null && Sentinel != null &&
        TopologyHealth.UnattachedReplica(member, SentinelStatus, Sentinel.AttachmentPrimary);

    internal PlanDecision Plan(DateTimeOffset now, PlanningPolicyContext policy) => Cluster != null
        ? ClusterPlanner.Plan(Target.Names.Name, Target.Cluster!, ClusterStatus, Cluster, now, policy)
        : SentinelPlanner.Plan(Target.Names.Name, Target.Sentinel!, SentinelStatus, Sentinel!, now, policy);
}

public sealed class OperationStateMachine(IKubeClient client, TimeProvider? clock = null)
{
    internal IKubeClient Client => client;
    internal DateTimeOffset Now => (clock ?? TimeProvider.System).GetUtcNow();

    // Failed is terminal, so it never owns the target lock. Only defer the exact
    // topology intent that failed, including member identities and desired values.
    internal static ValkeyOperationRecord? PreviousFailure(ExecutionSnapshot snapshot, TransitionPlan plan) =>
        snapshot.TopologyRetries.FirstOrDefault(op => op.Kind == plan.OperationKind &&
            op.PlanDigest == plan.PlanDigest && plan.Steps.Any(step => step.StepId == op.CurrentStepId));

    internal TimeSpan RetryAfter(ValkeyOperationRecord failure)
    {
        if (failure.UpdatedAt is not { } at || failure.Attempt is not int attempt || attempt < 1)
            return TimeSpan.Zero;
        // Double from five seconds, saturating before a large attempt can overflow.
        var delay = TimeSpan.FromSeconds(attempt >= 7 ? 300 : 5 << (attempt - 1));
        var elapsed = Now.UtcDateTime - at;
        return elapsed >= delay ? TimeSpan.Zero : elapsed < TimeSpan.Zero ? delay : delay - elapsed;
    }

    private sealed class Gate
    {
        internal readonly SemaphoreSlim Semaphore = new(1, 1);
        internal int Users;
    }

    private static readonly Dictionary<(string Namespace, string Kind, string Uid), Gate> Gates = [];
    private readonly Dictionary<(string Target, string Operation, string Step), TransitionStep> cache = [];
    private readonly Queue<(string, string, string)> order = new();

    public TransitionStep? TryGetDispatchedStep(string targetUid, ValkeyOperationRecord? checkpoint)
    {
        if (checkpoint is not { Id: { } id, CurrentStepId: { } step }) return null;
        lock (cache) return cache.GetValueOrDefault((targetUid, id, step));
    }

    internal void Remember(ValkeyOperationRecord op, TransitionStep step)
    {
        var key = (op.TargetUid!, op.Id!, op.CurrentStepId!);
        lock (cache)
        {
            if (cache.TryAdd(key, step)) order.Enqueue(key);
            if (order.Count > 256) cache.Remove(order.Dequeue());
        }
    }

    internal sealed class Cursor(OperationStateMachine owner, ExecutionSnapshot snapshot)
    {
        private string version = snapshot.Version;
        internal bool MutationStarted { get; set; }
        internal ValkeyOperationRecord? Rejection { get; private set; }
        internal ValkeyOperationRecord? Active => snapshot.Operation is { Phase: not (Succeeded or Failed) } op ? op : null;

        private async Task<(string Uid, string Version, ValkeyOperationRecord? Operation, string? CompletedRestoreUid)>
            ReadStatusAsync(IReader reader, CancellationToken ct)
        {
            var t = snapshot.Target;
            var key = new NamespacedName(t.Namespace, t.Names.Name);
            if (t.Names.IsCluster)
            {
                var c = await reader.GetAsync<ValkeyCluster>(key, ct);
                return (c.Metadata.Uid, c.Metadata.ResourceVersion, c.Status?.Operation, c.Status?.CompletedRestoreUid);
            }
            var s = await reader.GetAsync<ValkeySentinel>(key, ct);
            return (s.Metadata.Uid, s.Metadata.ResourceVersion, s.Status?.Operation, s.Status?.CompletedRestoreUid);
        }

        // A re-entrant acquisition does not issue SSA. Check that the observed lease is still current.
        internal async Task<bool> IsCurrentAsync(CancellationToken ct, IReader? reader = null)
        {
            var latest = await ReadStatusAsync(reader ?? owner.Client, ct);
            return latest.Uid == snapshot.Target.Uid && latest.Version == version;
        }

        internal ValkeyOperationRecord Start(string kind, string? requestUid = null) => new()
        {
            Kind = kind,
            TargetUid = snapshot.Target.Uid,
            Id = Guid.NewGuid().ToString("N"),
            StartedAt = owner.Now.UtcDateTime,
            Phase = Dispatched,
            RequestUid = requestUid
        };

        // Retry only a definitive outcome. A newer observation is required before dispatching any more work.
        internal async Task SaveRejectionAsync(ValkeyOperationRecord op, IReader? reader)
        {
            MutationStarted = false;
            // Preflight may have consumed the reconcile token. Limit cleanup to this status write.
            using var cleanup = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var ct = cleanup.Token;
            while (true)
            {
                try
                {
                    await SaveAsync(op, ct);
                    Rejection = op;
                    return;
                }
                catch (Exception e) when (KubeErrorHelper.IsConflict(e))
                {
                    var latest = await ReadStatusAsync(reader ?? owner.Client, ct);
                    // Kubernetes timestamps round-trip at microsecond precision.
                    if (latest.Version == version || latest.Uid != snapshot.Target.Uid ||
                        latest.CompletedRestoreUid != snapshot.CompletedRestoreUid ||
                        latest.Operation is not { Phase: Dispatched } current ||
                        current.TargetUid != latest.Uid || current.Id != op.Id || current.Kind != op.Kind ||
                        current.RequestUid != op.RequestUid || current.CurrentStepId != op.CurrentStepId ||
                        current.PlanDigest != op.PlanDigest ||
                        current.DeadlineAt?.Ticks / TimeSpan.TicksPerMicrosecond != op.DeadlineAt?.Ticks / TimeSpan.TicksPerMicrosecond)
                        throw;
                    version = latest.Version;
                }
            }
        }

        private static ValkeyOperationRecordApplyConfiguration Patch(ValkeyOperationRecord op) => new()
        {
            Id = op.Id,
            TargetUid = op.TargetUid,
            Kind = op.Kind,
            Phase = op.Phase,
            RequestUid = op.RequestUid,
            RequestGeneration = op.RequestGeneration,
            CurrentStepId = op.CurrentStepId,
            PlanDigest = op.PlanDigest,
            SourceMember = op.SourceMember,
            SourceNativeId = op.SourceNativeId,
            TargetMember = op.TargetMember,
            TargetNativeId = op.TargetNativeId,
            ExpectedEpoch = op.ExpectedEpoch,
            SlotRanges = op.SlotRanges,
            Attempt = op.Attempt,
            StartedAt = op.StartedAt,
            UpdatedAt = op.UpdatedAt,
            DeadlineAt = op.DeadlineAt,
            Message = op.Message
        };

        private ValkeyOperationRecordApplyConfiguration[] RetryPatches(ValkeyOperationRecord? op)
        {
            var retries = snapshot.TopologyRetries;
            if (op != null && snapshot.IsTopologyFailure(op))
                retries = retries.Where(previous => previous.Kind != op.Kind).Append(op);
            else if (op is { RequestUid: null, Phase: Succeeded })
                retries = retries.Where(previous => previous.Kind != op.Kind || previous.PlanDigest != op.PlanDigest);
            return retries.Select(Patch).ToArray();
        }

        internal async Task SaveAsync(ValkeyOperationRecord? op, CancellationToken ct, string? completedRestoreUid = null)
        {
            var t = snapshot.Target;
            ArgumentException.ThrowIfNullOrWhiteSpace(version);
            if (op != null) op.UpdatedAt = owner.Now.UtcDateTime;
            var patch = op == null ? null : Patch(op);
            var retries = RetryPatches(op);
            // SSA prunes omitted fields owned by this manager, including a prior restore marker.
            var restored = completedRestoreUid ?? snapshot.CompletedRestoreUid;
            var options = new ApplyOptions { FieldManager = FieldManagers.OperationExecutor, Force = true };
            if (t.Names.IsCluster)
            {
                var request = ValkeyClusterApplyConfiguration.Create(t.Names.Name, t.Namespace)
                    .WithUid(t.Uid).WithResourceVersion(version)
                    .WithStatus(ValkeyClusterStatusApplyConfiguration.Create().WithOperation(patch)
                        .WithTopologyRetries(retries).WithCompletedRestoreUid(restored));
                await owner.Client.Status().ApplyAsync(request, options, ct);
                version = request.Metadata!.ResourceVersion!;
            }
            else
            {
                var request = ValkeySentinelApplyConfiguration.Create(t.Names.Name, t.Namespace)
                    .WithUid(t.Uid).WithResourceVersion(version)
                    .WithStatus(ValkeySentinelStatusApplyConfiguration.Create().WithOperation(patch)
                        .WithTopologyRetries(retries).WithCompletedRestoreUid(restored));
                await owner.Client.Status().ApplyAsync(request, options, ct);
                version = request.Metadata!.ResourceVersion!;
            }
        }
    }

    internal async Task<ExecutionStatus> RunAsync(ExecutionSnapshot snapshot, Func<Cursor, Task<ExecutionStatus>> action, CancellationToken ct)
    {
        var t = snapshot.Target;
        var key = (t.Namespace, t.Names.Kind, t.Uid);
        Gate gate;
        lock (Gates)
        {
            if (!Gates.TryGetValue(key, out gate!)) Gates.Add(key, gate = new());
            gate.Users++;
        }
        try
        {
            await gate.Semaphore.WaitAsync(ct);
            var cursor = new Cursor(this, snapshot);
            try
            {
                if (cursor.Active is { } op && op.TargetUid != t.Uid) return ExecutionStatus.PreconditionFailed;
                return await action(cursor);
            }
            catch (Exception e) when (cursor.MutationStarted && (IsTransportFailure(e) || KubeErrorHelper.IsConflict(e)))
            {
                // Never refresh the CAS token or clear the durable dispatch on a lost response.
                // The wire client can wrap caller cancellation in an ambiguous transport error.
                ct.ThrowIfCancellationRequested();
                return ExecutionStatus.AmbiguousOutcomeAwaitingObservation;
            }
            catch (Exception e) when (KubeErrorHelper.IsConflict(e)) { return ExecutionStatus.PreconditionFailed; }
            finally { gate.Semaphore.Release(); }
        }
        finally
        {
            lock (Gates)
            {
                if (--gate.Users == 0)
                {
                    Gates.Remove(key);
                    gate.Semaphore.Dispose();
                }
            }
        }
    }

    internal static bool IsTransportFailure(Exception e) => e is IOException or System.Net.Sockets.SocketException
        or TimeoutException or OperationCanceledException or HttpRequestException;
}
