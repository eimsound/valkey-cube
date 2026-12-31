using KubeMachinery.Meta;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;

namespace ValkeyCube.Execution;

internal static class TransitionFailure
{
    // Server errors can echo credentials, ACL lines or command arguments. Only
    // select known categories, never include the reply or the exception itself.
    private const string Rejected = "Valkey rejected the request";
    private const string PodRejected = "Kubernetes rejected Pod creation";
    private const string Permission = "Valkey denied permission (NOPERM)";
    private const string Authentication = "Valkey authentication failed";
    private const string Tls = "TLS preflight failed";
    private const string Timeout = "Preflight timed out or was cancelled";
    private const string Transport = "Preflight connection failed";
    private const string Precondition = "Step preconditions no longer match";
    private const string Budget = "Pod eviction blocked by disruption budget";

    internal static string Describe(TransitionStep step, ExecutionStatus status, Exception? error)
    {
        if (status == ExecutionStatus.BlockedByDisruptionBudget) return Budget;
        var cause = error switch
        {
            Resp3ServerException e when e.Message.StartsWith("NOPERM ", StringComparison.Ordinal) => Permission,
            Resp3ServerException e when e.Message.StartsWith("NOAUTH ", StringComparison.Ordinal) ||
                e.Message.StartsWith("WRONGPASS ", StringComparison.Ordinal) => Authentication,
            Resp3ServerException => Rejected,
            KubeApiException when step is EnsureMemberStep => PodRejected,
            ExecutionPreflightException => Tls,
            TimeoutException or OperationCanceledException => Timeout,
            not null => Transport,
            _ => Precondition
        };
        return Summary(step, cause);
    }

    // Reconstruct a known summary when replaying status after a restart. Do not
    // propagate free-form messages from a previous writer to conditions or logs.
    internal static string FromCheckpoint(TransitionPlan plan, ValkeyOperationRecord failure)
    {
        var step = plan.Steps.FirstOrDefault(s => s.StepId == failure.CurrentStepId);
        if (step == null) return "Previous transition failed";
        foreach (var cause in new[] { Rejected, PodRejected, Permission, Authentication, Tls, Timeout, Transport, Precondition })
            if (Summary(step, cause) == failure.Message) return failure.Message;
        return Summary(step, "Previous attempt failed");
    }

    private static string Summary(TransitionStep step, string cause)
    {
        // Only the first CONFIG SET can fail definitively. A later rejection
        // after a successful write stays fenced as an ambiguous outcome.
        var action = step switch
        {
            DynamicConfigSetStep { Directives: [var first, ..] } s =>
                $"CONFIG SET {SafeDirective(first.Key)} on {s.TargetMember}",
            DynamicConfigSetStep s => $"CONFIG REWRITE on {s.TargetMember}",
            AclLoadStep s => $"ACL LOAD on {s.TargetMember}",
            SentinelSetStep s => $"SENTINEL SET on {s.VoterMember}",
            SentinelResetStep s => $"SENTINEL RESET on {s.VoterMember}",
            ClusterMeetStep s => $"CLUSTER MEET on {s.CoordinatorMember}",
            ClusterAddSlotsRangeStep s => $"CLUSTER ADDSLOTSRANGE on {s.TargetMember}",
            ClusterReplicateStep s => $"CLUSTER REPLICATE on {s.ReplicaMember}",
            ReplicaOfStep s => $"REPLICAOF on {s.ReplicaMember}",
            ControlledClusterFailoverStep s => $"CLUSTER FAILOVER on {s.TargetReplicaMember}",
            ControlledSentinelFailoverStep s => $"SENTINEL FAILOVER on {s.CoordinatorVoterMember}",
            ClusterMigrateSlotsStep s => $"Slot migration from {s.SourcePrimaryMember}",
            ClusterForgetStep => "CLUSTER FORGET",
            _ => step.GetType().Name
        };
        var hint = cause == Rejected && action.StartsWith("CONFIG SET maxclients ", StringComparison.Ordinal)
            ? ". Check the server open-file limit (nofile)" : "";
        var message = $"{cause} during {action}{hint}";
        return message.Length <= 512 ? message : message[..512];
    }

    private static string SafeDirective(string key) =>
        ValkeyConfigSchema.TryGetDataRule(key, out var rule) ? rule.Name :
        key is "appendfsync" or "save" or "tls-auto-reload-interval" ? key : "directive";
}
