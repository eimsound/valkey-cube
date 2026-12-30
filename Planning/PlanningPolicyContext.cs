using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;

namespace ValkeyCube.Planning;

public sealed record UtilizationSample(DateTimeOffset At, decimal MemoryPercent, decimal? CpuPercent = null);
public sealed record MemberHealthSample(string Member, DateTimeOffset At, bool Healthy, string? RunId = null);
public sealed record VolumeReplacement(string Member, int ExpectedIncarnation, string ExpectedPvcUid);
public sealed record ColdRestoreInput(string RestoreName, BackupManifest Manifest, ValkeyS3DestinationSpec S3,
    string IsolatedS3Prefix, string ManifestSha256, string? RestoreUid = null,
    ValkeyBackupSpoolSpec? Spool = null, string? ToolImage = null);

public sealed record PlanningPolicyContext
{
    public IReadOnlyList<MemberHealthSample> HealthHistory { get; init; } = [];
    public IReadOnlyList<UtilizationSample> UtilizationHistory { get; init; } = [];
    public DateTimeOffset? LastFailoverAt { get; init; }
    public DateTimeOffset? LastScaleAt { get; init; }
    public IReadOnlyList<DateTimeOffset> FlapHistory { get; init; } = [];
    public string? ActiveBackupBarrierUid { get; init; }
    public string? ActiveRestoreBarrierUid { get; init; }
    public ColdRestoreInput? ColdRestore { get; init; }
    public VolumeReplacement? Recovery { get; init; }
    public bool OperatorSecondaryPasswordActive { get; init; }
    public bool ConfigMapMissing { get; init; }
    public DateTimeOffset? TlsPendingSince { get; init; }
    public int MaxSlotsPerBatch { get; init; } = 1024;
    // Optional original action. Use it only when its digest matches the durable checkpoint.
    public TransitionStep? DispatchedStep { get; init; }
}
