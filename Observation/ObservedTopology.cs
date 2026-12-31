using System.Net;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

public abstract record Observation<T>
{
    private Observation() { }
    public sealed record Known(T Value) : Observation<T>;
    public sealed record Unknown(string Reason) : Observation<T>;
    public sealed record Unreachable(string Error) : Observation<T>;
}

public enum OperatorCredentialUsed { Primary, Secondary }
public enum ObservedNodeRole { Primary, Replica, Sentinel }
public enum TlsRotationStatus { Disabled, Converged, PendingReload, Unknown }
public enum ObjectPresence { Missing, Present, Conflicting }
public enum GuardBlockReason { VolumeIncarnationMismatch, NativeIdentityMismatch }
public enum TopologyHealthVerdict { Unbootstrapped, Healthy, Degraded, Unknown, RecoveryRequired }

public sealed record ConfigDriftEntry(string? Actual, string Desired)
{
    internal bool RaisesByteLimit(long current) =>
        current > 0 && ObservationPass.TryBytes(Desired, out var requested) && (requested == 0 || requested > current);
}
public sealed record CertificateIdentity(string SerialNumber, string Sha256Fingerprint);
public sealed record ObservedUser(string Username, string SecretName, string? SecretResourceVersion, bool PasswordAvailable)
{
    internal string? UserUid { get; init; }
    internal long? Generation { get; init; }
}
public enum TlsSecretProblem
{
    TlsSecretUnavailable, InvalidTlsCa, InvalidTlsCertificate, InvalidTlsKey,
    TlsCertificateNotYetValid, TlsCertificateExpired, TlsServiceSanMismatch
}
public sealed record TlsSecretIssue(TlsSecretProblem Problem, string Message);

public sealed record ObservedArtifacts(string? AclSecretResourceVersion, string? TlsSecretResourceVersion,
    Observation<CertificateIdentity> DesiredCertificate, IReadOnlyList<ObservedUser> Users,
    IReadOnlyList<string> Issues)
{
    public TlsSecretIssue? TlsIssue { get; init; }
    internal ObservedServiceSelectors? ServiceSelectors { get; init; }
    internal bool DataConfigDrifted { get; init; }
}

public sealed record ObservedVote(bool? Tilt, ValkeyEndpoint Master, ValkeyEndpoint? ReportedAddress,
    bool QuorumAvailable, IReadOnlyList<string> MasterFlags, IReadOnlyList<ValkeyEndpoint> Replicas,
    IReadOnlyList<ValkeyEndpoint> OtherSentinels)
{
    // Keep unavailable peers in the inventory for stale-entry detection.
    internal IReadOnlyList<ValkeyEndpoint> UnavailableSentinels { get; init; } = [];
}

public sealed record ObservedNodeRuntime(string RunId, string? NativeId, Version Version, ObservedNodeRole Role,
    Observation<long> ReplicationOffset, Observation<long> ReplicationLagBytes, Observation<long> LastPrimaryAckSeconds,
    ValkeyEndpoint? PrimaryEndpoint, string? PrimaryLinkStatus, bool? SyncInProgress,
    MemoryInfo? Memory, PersistenceInfo? Persistence, OperatorCredentialUsed OperatorCredentialUsed,
    IReadOnlyDictionary<string, ConfigDriftEntry> DynamicConfigDrift, string AclDigest, bool AclDrifted,
    TlsRotationStatus TlsRotationStatus, RemoteCertificateInfo? RemoteCertificate, TlsInfo? Tls,
    ObservedVote? Vote, string? ClusterState, IReadOnlySet<string> KnownClusterNodeIds)
{
    internal DateTimeOffset? AclObservedAt { get; init; }
    // Changing the on-disk format is unsafe during automatic config convergence.
    public ConfigDriftEntry? AppendOnlyDrift { get; init; }
    public ReplicationInfo? Replication { get; init; }
    public bool? KeyspaceEmpty { get; init; }
    public bool HasDownstreamReplicas { get; init; }
}

public sealed record ObservedMember(string Name, MemberTier Tier, int? ShardId, int MemberId, int Incarnation,
    string? RecordedNativeId, string? RecordedPodUid, string? RecordedPvcUid, ObjectPresence PodPresence, string? PodUid, string? PodResourceVersion,
    string? PodPhase, string? PodAddress, bool PodReady, bool PodTerminating, GuardBlockReason? GuardFailure,
    Observation<string> Zone, string? CurrentRoleLabel, bool StaticConfigDrifted,
    string? PodImage, string? ExporterImage, bool ImageDrifted, bool PodTemplateDrifted,
    string PvcName, ObjectPresence PvcPresence, string? PvcUid, bool PvcBound, string? PvcPhase,
    Observation<ObservedNodeRuntime> Runtime)
{
    internal bool Serving { get; init; }
    internal decimal? MemoryLimitBytes { get; init; }
    // IPAddress.ScopeId is mutable. Do not expose shared references.
    public IPAddress? PodIp => IPAddress.TryParse(PodAddress, out var ip) ? ip : null;
    internal ObservedNodeRuntime? Live => (Runtime as Observation<ObservedNodeRuntime>.Known)?.Value;
}

public sealed record ObservedClusterShard(int ShardId, IReadOnlyList<ObservedMember> Members,
    Observation<string> PrimaryMember, IReadOnlyList<SlotRange> Slots);

public sealed record ObservedClusterTopology(IReadOnlyList<ObservedClusterShard> Shards,
    IReadOnlyList<ObservedMember> Readers, IReadOnlyList<ObservedMember> Orphans,
    IReadOnlyList<ObservedMember> RetainedPvcs, IReadOnlySet<string> StaleClusterNodeIds,
    int AssignedSlotCount, IReadOnlyList<SlotRange> UnassignedSlotRanges,
    IReadOnlyList<int> ConflictingSlots, IReadOnlyList<SlotMigration> Migrations,
    Observation<long> MaxClusterEpoch, IReadOnlyDictionary<string, IReadOnlyList<SlotRange>> SlotsByNativeId,
    ObservedArtifacts Artifacts, TopologyHealthVerdict Health, IReadOnlyList<string> Reasons)
{
    internal IReadOnlyDictionary<string, NodeReadings> Readings { get; init; } = new Dictionary<string, NodeReadings>();
}

public sealed record ObservedSentinelTopology(IReadOnlyList<ObservedMember> Core,
    IReadOnlyList<ObservedMember> Readers, IReadOnlyList<ObservedMember> Voters,
    IReadOnlyList<ObservedMember> Orphans, IReadOnlyList<ObservedMember> RetainedPvcs, Observation<string> ConsensusPrimaryMember,
    ObservedArtifacts Artifacts, TopologyHealthVerdict Health, IReadOnlyList<string> Reasons)
{
    internal ObservedMember? AttachmentPrimary => ConsensusPrimaryMember is Observation<string>.Known elected
        ? Core.SingleOrDefault(m => m.Name == elected.Value)
        : Health == TopologyHealthVerdict.Unbootstrapped ? Core.SingleOrDefault(m => m.MemberId == 0) : null;
}
