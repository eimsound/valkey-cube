using System.Collections.Immutable;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using ValkeyCube.Workloads.Jobs;
using static ValkeyCube.Api.V1alpha1.ValkeyOperationPhases;

namespace ValkeyCube.Execution;

public sealed record BackupShardSource(BackupShardTarget Target, string MemberName, string PvcName, string PvcUid)
{
    public string ShardId => Target.ShardId;
}

public sealed record AcquiredBackupBarrier(string TargetUid, string RequestUid, string OperationId,
    IReadOnlyList<BackupShardSource> ShardSources, long? Epoch, string Fingerprint, string? PrimaryMember)
{
    public IReadOnlyList<BackupShardTarget> Sources => ShardSources.Select(s => s.Target).ToImmutableArray();
}

public sealed partial class PeripheralOperationCoordinator
{
    private static string Hash(string text) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));

    private static string? Fingerprint(ExecutionSnapshot snapshot)
    {
        if (snapshot.Sentinel is { } sentinel)
        {
            if (sentinel.Health is TopologyHealthVerdict.Unknown or TopologyHealthVerdict.RecoveryRequired ||
                sentinel.ConsensusPrimaryMember is not Observation<string>.Known p ||
                sentinel.Core.SingleOrDefault(m => m.Name == p.Value) is not
                { PodUid: { Length: > 0 } uid, Live: { Role: ObservedNodeRole.Primary, RunId: { Length: > 0 } run } })
                return null;
            return Hash($"{p.Value}|{uid}|{run}");
        }
        if (snapshot.Cluster is not
            {
                AssignedSlotCount: 16384, UnassignedSlotRanges.Count: 0, ConflictingSlots.Count: 0, Migrations.Count: 0,
                MaxClusterEpoch: Observation<long>.Known epoch
            } c) return null;
        var fingerprint = new StringBuilder().Append(epoch.Value);
        var covered = new bool[16384];
        foreach (var shard in c.Shards.OrderBy(s => s.ShardId))
        {
            if (shard.PrimaryMember is not Observation<string>.Known leader ||
                snapshot.Members.GetValueOrDefault(leader.Value)?.Live?.NativeId is not { } native ||
                !shard.Slots.SequenceEqual(c.SlotsByNativeId.GetValueOrDefault(native, []))) return null;
            fingerprint.Append('|').Append(shard.ShardId).Append(':').Append(native);
            foreach (var range in shard.Slots)
            {
                if (range.Start < 0 || range.End >= covered.Length || range.Start > range.End) return null;
                for (int i = range.Start; i <= range.End; i++)
                {
                    if (covered[i]) return null;
                    covered[i] = true;
                }
                fingerprint.Append('/').Append(range.Start).Append('-').Append(range.End);
            }
        }
        return covered.All(v => v) ? Hash(fingerprint.ToString()) : null;
    }

    private IReadOnlyList<BackupShardSource>? Sources(ExecutionSnapshot snapshot, bool fallback)
    {
        var targets = ImmutableArray.CreateBuilder<BackupShardSource>();
        var t = snapshot.Target;
        static bool Healthy(ObservedMember m) => m is
        {
            PodPresence: ObjectPresence.Present, PodReady: true, PodTerminating: false, PodIp: not null,
            PvcBound: true, PvcUid: { Length: > 0 }, GuardFailure: null, Live: not null
        } && m.Live.Persistence is not ({ Loading: true } or { LastSaveStatus: "err" } or { LastAofWriteStatus: "err" });

        bool Select(string id, Observation<string> leader, IEnumerable<ObservedMember> members, IReadOnlyList<SlotRange> slots)
        {
            if (leader is not Observation<string>.Known p || !snapshot.Members.TryGetValue(p.Value, out var primary) ||
                primary.Live?.Role != ObservedNodeRole.Primary) return false;
            var source = members.Where(m => Healthy(m) && m.Live is
            {
                Role: ObservedNodeRole.Replica, PrimaryLinkStatus: "up", SyncInProgress: false,
                PrimaryEndpoint: { Port: ValkeyConfigRenderer.DataPort } upstream,
                ReplicationLagBytes: Observation<long>.Known { Value: >= 0 } lag
            } && lag.Value <= t.Placement.Failback.MaxLagBytes && upstream.Host == primary.PodAddress).OrderBy(m => m.Tier).ThenBy(m => m.Name, StringComparer.Ordinal)
                .FirstOrDefault() ?? (fallback && Healthy(primary) ? primary : null);
            if (source == null) return false;
            targets.Add(new(new(id, source.PodIp!.ToString(), ValkeyConfigRenderer.DataPort, slots.ToImmutableArray(),
                t.Tls.Enabled ? WorkloadNaming.PodFqdn(source.Name, t.Names.Peers, t.Namespace, clusterDomain) : null),
                source.Name, source.PvcName, source.PvcUid!));
            return true;
        }

        if (snapshot.Cluster is { } c)
        {
            foreach (var shard in c.Shards.OrderBy(s => s.ShardId))
                if (!Select(shard.ShardId.ToString(CultureInfo.InvariantCulture), shard.PrimaryMember,
                    shard.Members.Concat(c.Readers), shard.Slots)) return null;
        }
        else if (snapshot.Sentinel is { } s && !Select("0", s.ConsensusPrimaryMember, s.Core.Concat(s.Readers), [])) return null;
        return targets.ToImmutable();
    }

    public async Task<(ExecutionStatus Status, AcquiredBackupBarrier? Barrier)> AcquireBackupBarrierAsync(
        ExecutionSnapshot snapshot, string backupUid, bool allowPrimaryFallback, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(backupUid);
        AcquiredBackupBarrier? token = null;
        var status = await State.RunAsync(snapshot, async cursor =>
        {
            if (cursor.Active is { } active && (active.Kind != "BackupBarrier" || active.RequestUid != backupUid))
                return ExecutionStatus.Blocked;
            if (Fingerprint(snapshot) is not { } fingerprint || Sources(snapshot, allowPrimaryFallback) is not { } sources)
                return ExecutionStatus.Blocked;
            // Re-entry must recover the same endpoints and pre-capture evidence, even after a restart.
            var selection = Hash(string.Join('|', sources.Select(s =>
                $"{s.ShardId}/{s.Target.EndpointHost}/{s.Target.TlsServerName}/{s.MemberName}/{s.PvcName}/{s.PvcUid}")));
            var op = cursor.Active ?? cursor.Start("BackupBarrier", backupUid);
            if (cursor.Active == null)
            {
                op.PlanDigest = fingerprint;
                op.CurrentStepId = selection;
                op.ExpectedEpoch = (snapshot.Cluster?.MaxClusterEpoch as Observation<long>.Known)?.Value;
                op.SourceMember = (snapshot.Sentinel?.ConsensusPrimaryMember as Observation<string>.Known)?.Value;
                await cursor.SaveAsync(op, ct);
            }
            else if (op.PlanDigest != fingerprint || op.CurrentStepId != selection) return ExecutionStatus.Blocked;
            else if (!await cursor.IsCurrentAsync(ct)) return ExecutionStatus.PreconditionFailed;
            token = new(snapshot.Target.Uid, backupUid, op.Id!, sources, op.ExpectedEpoch, fingerprint, op.SourceMember);
            return ExecutionStatus.Succeeded;
        }, ct);
        return (status, token);
    }

    public Task<ExecutionStatus> VerifyAndReleaseBackupBarrierAsync(ExecutionSnapshot snapshot,
        AcquiredBackupBarrier barrier, CancellationToken ct) =>
        FinishBackupAsync(snapshot, barrier.RequestUid, barrier, false, ct);

    public Task<ExecutionStatus> VerifyAndReleaseBackupBarrierAsync(ExecutionSnapshot snapshot, string backupUid,
        CancellationToken ct) => FinishBackupAsync(snapshot, backupUid, null, false, ct);

    public Task<ExecutionStatus> AbortBackupBarrierAsync(ExecutionSnapshot snapshot, string backupUid, CancellationToken ct) =>
        FinishBackupAsync(snapshot, backupUid, null, true, ct);

    private Task<ExecutionStatus> FinishBackupAsync(ExecutionSnapshot snapshot, string uid, AcquiredBackupBarrier? barrier,
        bool abort, CancellationToken ct) => State.RunAsync(snapshot, async cursor =>
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(uid);
        if (cursor.Active is not { Kind: "BackupBarrier" } active || active.RequestUid != uid ||
            !abort && string.IsNullOrEmpty(active.PlanDigest) ||
            barrier != null && (active.Id != barrier.OperationId || barrier.TargetUid != snapshot.Target.Uid ||
                barrier.Fingerprint != active.PlanDigest))
            return ExecutionStatus.PreconditionFailed;
        var op = active.DeepCopy();
        bool verified = !abort && Fingerprint(snapshot) == active.PlanDigest;
        op.Phase = verified ? Succeeded : Failed;
        op.Message = verified ? "Backup verified" : abort ? "Capture aborted" : "Capture topology changed";
        await cursor.SaveAsync(op, ct);
        return verified || abort ? ExecutionStatus.Succeeded : ExecutionStatus.Failed;
    }, ct);
}
