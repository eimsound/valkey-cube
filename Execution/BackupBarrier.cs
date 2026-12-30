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

public sealed record AcquiredBackupBarrier(string TargetUid, string RequestUid, string OperationId,
    IReadOnlyList<BackupShardTarget> Sources, long? Epoch, string Fingerprint, string? PrimaryMember);

public sealed partial class PeripheralOperationCoordinator
{
    private static string Hash(string text) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));

    private static string? Fingerprint(ExecutionSnapshot snapshot)
    {
        if (snapshot.Sentinel != null)
            return snapshot.Sentinel.ConsensusPrimaryMember is Observation<string>.Known p ? Hash(p.Value) : null;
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

    private IReadOnlyList<BackupShardTarget>? Sources(ExecutionSnapshot snapshot, bool fallback)
    {
        var targets = ImmutableArray.CreateBuilder<BackupShardTarget>();
        var t = snapshot.Target;
        static bool Healthy(ObservedMember m) => m is
        {
            PodPresence: ObjectPresence.Present, PodReady: true, PodTerminating: false, PodIp: not null,
            PvcBound: true, GuardFailure: null, Live: not null
        } && m.Live.Persistence is not ({ Loading: true } or { LastSaveStatus: "err" } or { LastAofWriteStatus: "err" });

        bool Select(string id, Observation<string> leader, IEnumerable<ObservedMember> members, IReadOnlyList<SlotRange> slots)
        {
            if (leader is not Observation<string>.Known p || !snapshot.Members.TryGetValue(p.Value, out var primary) ||
                primary.Live?.Role != ObservedNodeRole.Primary) return false;
            var source = members.Where(m => Healthy(m) && m.Live is
            {
                Role: ObservedNodeRole.Replica, PrimaryLinkStatus: "up", SyncInProgress: false,
                PrimaryEndpoint: { Port: ValkeyConfigRenderer.DataPort } upstream,
                ReplicationLagBytes: Observation<long>.Known { Value: 0 }
            } && upstream.Host == primary.PodAddress).OrderBy(m => m.Tier).ThenBy(m => m.Name, StringComparer.Ordinal)
                .FirstOrDefault() ?? (fallback && Healthy(primary) ? primary : null);
            if (source == null) return false;
            targets.Add(new(id, source.PodIp!.ToString(), ValkeyConfigRenderer.DataPort, slots.ToImmutableArray(),
                t.Tls.Enabled ? WorkloadNaming.PodFqdn(source.Name, t.Names.Peers, t.Namespace, clusterDomain) : null));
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
            var selection = Hash(string.Join('|', sources.Select(s => $"{s.ShardId}/{s.EndpointHost}/{s.TlsServerName}")));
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
        AcquiredBackupBarrier barrier, CancellationToken ct) => FinishBackupAsync(snapshot, barrier.RequestUid, barrier, ct);

    public Task<ExecutionStatus> AbortBackupBarrierAsync(ExecutionSnapshot snapshot, string backupUid, CancellationToken ct) =>
        FinishBackupAsync(snapshot, backupUid, null, ct);

    private Task<ExecutionStatus> FinishBackupAsync(ExecutionSnapshot snapshot, string uid, AcquiredBackupBarrier? barrier,
        CancellationToken ct) => State.RunAsync(snapshot, async cursor =>
    {
        if (cursor.Active is not { Kind: "BackupBarrier" } active || active.RequestUid != uid ||
            barrier != null && (active.Id != barrier.OperationId || barrier.TargetUid != snapshot.Target.Uid))
            return ExecutionStatus.PreconditionFailed;
        var op = active.DeepCopy();
        bool verified = barrier != null && op.PlanDigest == barrier.Fingerprint && Fingerprint(snapshot) == barrier.Fingerprint;
        op.Phase = verified ? Succeeded : Failed;
        op.Message = verified ? "Backup verified" : barrier == null ? "Capture aborted" : "Capture topology changed";
        await cursor.SaveAsync(op, ct);
        return verified || barrier == null ? ExecutionStatus.Succeeded : ExecutionStatus.Failed;
    }, ct);
}
