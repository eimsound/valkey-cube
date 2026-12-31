using System.Collections.Immutable;
using System.Net;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using ValkeyCube.Workloads.Jobs;

namespace ValkeyCube.Planning;

public enum PlanBlockKind
{
    ActiveBarrier, AmbiguousTopology, RecoveryRequired, AwaitingBootstrapRestore, AwaitingPodReadiness,
    DispatchedOperationInFlight, VerificationTimedOut, Stabilizing, CooldownActive, FlapCircuitOpen,
    ZoneQuorumUnsafe, MemoryCeilingExceeded, AwaitingReaderEndpoint, AwaitingCoreReplicaEndpoint, AwaitingSentinelQuorum
}

public abstract record PlanDecision
{
    private PlanDecision() { }
    public sealed record NoOp(string Reason, bool CanRetireOperatorSecondaryPassword = false) : PlanDecision;
    public sealed record Paused(string Reason) : PlanDecision;
    public sealed record Blocked(PlanBlockKind Kind, string Reason, TimeSpan? RequeueAfter = null) : PlanDecision;
    public sealed record Execute(TransitionPlan Plan) : PlanDecision;
    internal sealed record PersistReplicaConfig(ReplicaOfStep Attachment) : PlanDecision;
}

public sealed record TransitionPlan
{
    public string OperationKind { get; }
    public string PlanDigest { get; }
    public IReadOnlyList<TransitionStep> Steps { get; }
    private readonly ImmutableArray<ValkeyMemberRecord> members;
    // The API uses mutable DTOs. Keep the snapshot private even from consumers of the plan.
    public IReadOnlyList<ValkeyMemberRecord> DesiredMembers => members.Select(m => m.DeepCopy()).ToImmutableArray();
    public int NextShardId { get; }
    public int NextMemberId { get; }
    public bool CanRetireOperatorSecondaryPassword { get; }

    internal TransitionPlan(string kind, IEnumerable<TransitionStep> steps, IEnumerable<ValkeyMemberRecord> desired,
        int nextShardId, int nextMemberId, bool canRetire)
    {
        OperationKind = kind;
        Steps = steps.ToImmutableArray();
        if (Steps.Count == 0) throw new ArgumentException("An executable plan needs a step", nameof(steps));
        members = desired.ToImmutableArray();
        NextShardId = nextShardId;
        NextMemberId = nextMemberId;
        CanRetireOperatorSecondaryPassword = canRetire;
        PlanDigest = Convert.ToHexStringLower(SHA256.HashData(
            JsonSerializer.SerializeToUtf8Bytes(Steps, StepJson.Default.IReadOnlyListTransitionStep)));
    }
}

public enum PvcLifecycleTransition { WhenScaled, WhenReplaced }

public sealed record MemberExpectation(string Member, string? NativeId, string? RunId, string? PodUid,
    string? NumericAddress, string? PvcUid);

[JsonDerivedType(typeof(ProjectInfrastructureStep), "infrastructure")]
[JsonDerivedType(typeof(ProjectFilesStep), "files")]
[JsonDerivedType(typeof(EnsureMemberStep), "ensure")]
[JsonDerivedType(typeof(SyncRoleLabelStep), "label")]
[JsonDerivedType(typeof(ClusterMeetStep), "meet")]
[JsonDerivedType(typeof(ClusterAddSlotsRangeStep), "add")]
[JsonDerivedType(typeof(ClusterReplicateStep), "replicate")]
[JsonDerivedType(typeof(ReplicaOfStep), "replicaof")]
[JsonDerivedType(typeof(DynamicConfigSetStep), "config")]
[JsonDerivedType(typeof(SentinelSetStep), "set")]
[JsonDerivedType(typeof(SentinelResetStep), "reset")]
[JsonDerivedType(typeof(AclLoadStep), "acl")]
[JsonDerivedType(typeof(ControlledClusterFailoverStep), "cluster-failover")]
[JsonDerivedType(typeof(ControlledSentinelFailoverStep), "sentinel-failover")]
[JsonDerivedType(typeof(ClusterMigrateSlotsStep), "migrate")]
[JsonDerivedType(typeof(ClusterForgetStep), "forget")]
[JsonDerivedType(typeof(DeleteReplacedPvcStep), "delete-replaced-pvc")]
[JsonDerivedType(typeof(EvictMemberPodStep), "evict")]
public abstract record TransitionStep
{
    public IReadOnlyList<MemberExpectation> Expectations { get; internal init; } = [];
    [JsonIgnore]
    public string StepId => Convert.ToHexStringLower(SHA256.HashData(
        JsonSerializer.SerializeToUtf8Bytes(this, StepJson.Default.TransitionStep)));
}

public sealed record ProjectInfrastructureStep(IReadOnlyList<int> ActiveShardIds, MemberRole ReadRole = MemberRole.Replica) : TransitionStep;
public sealed record ProjectFilesStep(IPAddress? InitialSentinelPrimaryIp) : TransitionStep
{
    private readonly string? address = InitialSentinelPrimaryIp?.ToString();
    public IPAddress? InitialSentinelPrimaryIp => address == null ? null : IPAddress.Parse(address);
}
public sealed record EnsureMemberStep(WorkloadMember Member, ColdRestorePodOptions? ColdRestore = null) : TransitionStep
{
    private readonly ColdRestorePodOptions? options = Copy(ColdRestore);
    public ColdRestorePodOptions? ColdRestore => Copy(options);
    private static ColdRestorePodOptions? Copy(ColdRestorePodOptions? value) => value == null ? null :
        value with { S3 = value.S3.DeepCopy(), Spool = value.Spool?.DeepCopy() };
}
public sealed record SyncRoleLabelStep(WorkloadMember Member, bool Serving = false) : TransitionStep
{
    [JsonIgnore]
    internal string RoleLabel => WorkloadLabels.RoleValue(Member, Serving);
}
public sealed record ClusterMeetStep(string CoordinatorMember, string? ExpectedCoordinatorNativeId,
    IPAddress PeerNumericIp, int PeerPort, string PeerMember) : TransitionStep
{
    private readonly string address = PeerNumericIp.ToString();
    public IPAddress PeerNumericIp => IPAddress.Parse(address);
}
public sealed record ClusterAddSlotsRangeStep(string TargetMember, string ExpectedTargetNativeId,
    IReadOnlyList<SlotRange> SlotRanges) : TransitionStep;
public sealed record ClusterReplicateStep(string ReplicaMember, string? ExpectedReplicaNativeId,
    string PrimaryMember, string ExpectedPrimaryNativeId) : TransitionStep;
public sealed record ReplicaOfStep(string ReplicaMember, string? ExpectedReplicaRunId,
    ValkeyEndpoint? PrimaryEndpoint, bool RewriteConfig = false) : TransitionStep;
public sealed record DynamicConfigSetStep(string TargetMember, string? ExpectedNativeOrRunId,
    IReadOnlyList<KeyValuePair<string, string>> Directives, bool RewriteConfig) : TransitionStep;
public sealed record SentinelSetStep(string VoterMember, string ExpectedVoterMyId, string PrimaryName,
    IReadOnlyList<KeyValuePair<string, string>> Directives, bool FlushConfig = true) : TransitionStep;
public sealed record SentinelResetStep(string VoterMember, string ExpectedVoterMyId, string PrimaryName) : TransitionStep;
public sealed record AclLoadStep(string TargetMember, string? ExpectedNativeOrRunId) : TransitionStep;
public sealed record ControlledClusterFailoverStep(string TargetReplicaMember, string ExpectedTargetNativeId,
    string CurrentPrimaryMember, string ExpectedPrimaryNativeId, long? ExpectedEpoch) : TransitionStep;
// COORDINATED elects a replica. Only a subsequent quorum observation identifies the winner.
public sealed record ControlledSentinelFailoverStep(string CoordinatorVoterMember, string ExpectedVoterMyId,
    string PrimaryName, string CurrentPrimaryMember) : TransitionStep;
public sealed record ClusterMigrateSlotsStep(string SourcePrimaryMember, string ExpectedSourceNativeId,
    string TargetPrimaryMember, string ExpectedTargetNativeId, IReadOnlyList<SlotRange> SlotRanges,
    long? ExpectedEpoch) : TransitionStep;
public sealed record ClusterForgetStep(string ForgottenNativeId, IReadOnlyList<string> SurvivingRecipientMembers) : TransitionStep;
public sealed record DeleteReplacedPvcStep(string PvcName, string ExpectedPvcUid) : TransitionStep;
public sealed record EvictMemberPodStep(string MemberName, string ExpectedPodUid, string PvcName,
    string? ExpectedPvcUid, PvcLifecycleTransition? PvcTransition) : TransitionStep;

// Ordered records and arrays only. Include the discriminator, endpoints and preconditions in both hashes.
[JsonSourceGenerationOptions(Converters = [typeof(NumericAddressConverter)])]
[JsonSerializable(typeof(IReadOnlyList<TransitionStep>))]
internal partial class StepJson : JsonSerializerContext;

internal sealed class NumericAddressConverter : JsonConverter<IPAddress>
{
    public override IPAddress Read(ref Utf8JsonReader reader, Type type, JsonSerializerOptions options) =>
        IPAddress.Parse(reader.GetString()!);
    public override void Write(Utf8JsonWriter writer, IPAddress value, JsonSerializerOptions options) =>
        writer.WriteStringValue(value.ToString());
}
