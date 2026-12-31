using System.Net;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Cursor = ValkeyCube.Execution.OperationStateMachine.Cursor;
using static ValkeyCube.Execution.ExecutionStatus;

namespace ValkeyCube.Execution;

public sealed partial class TransitionExecutor
{
    internal async Task<IValkeyExecutionSession?> VerifiedSessionAsync(ExecutionSnapshot snapshot, ObservedMember member,
        string? expected, InternalCredentialBundle credentials, CancellationToken ct)
    {
        if (member.Live == null || member.PodIp == null || member.PodTerminating || member.PodPresence != ObjectPresence.Present)
            return null;
        var session = await transport.ConnectAsync(snapshot.Target, member, credentials, ct);
        try
        {
            if (await session.RunIdAsync() == member.Live.RunId)
            {
                var id = member.Tier == MemberTier.Sentinel ? await session.SentinelMyIdAsync() :
                    snapshot.Cluster != null ? await session.ClusterMyIdAsync() : member.Live.RunId;
                if (id == (member.Live.NativeId ?? member.Live.RunId) && (expected == null || id == expected))
                    return session;
            }
        }
        catch { session.Dispose(); throw; }
        session.Dispose();
        return null;
    }

    // A server rejection rules out this command only. Keep any earlier writes in the step fenced.
    private static async Task SendAsync(Cursor cursor, Func<Task> command)
    {
        bool previous = cursor.MutationStarted;
        cursor.MutationStarted = true;
        try { await command(); }
        catch (Resp3ServerException)
        {
            cursor.MutationStarted = previous;
            throw;
        }
    }

    private async Task<ExecutionStatus> RunWireAsync(Cursor cursor, ExecutionSnapshot snapshot, TransitionStep step,
        InternalCredentialBundle credentials, CancellationToken ct)
    {
        Task<IValkeyExecutionSession?> Open(string name, string? id) =>
            snapshot.Members.TryGetValue(name, out var m) ? VerifiedSessionAsync(snapshot, m, id, credentials, ct)
                : Task.FromResult<IValkeyExecutionSession?>(null);

        if (step is ClusterForgetStep forget)
        {
            foreach (var recipient in forget.SurvivingRecipientMembers)
            {
                using var survivor = await Open(recipient, null);
                if (survivor == null) return PreconditionFailed;
                try { await SendAsync(cursor, () => survivor.ClusterForgetAsync(forget.ForgottenNativeId)); }
                catch (Resp3ServerException e) when (e.Message.Contains("Unknown node", StringComparison.OrdinalIgnoreCase)) { }
            }
            return Succeeded;
        }

        var (member, expected) = step switch
        {
            ClusterMeetStep s => (s.CoordinatorMember, s.ExpectedCoordinatorNativeId),
            ClusterAddSlotsRangeStep s => (s.TargetMember, s.ExpectedTargetNativeId),
            ClusterReplicateStep s => (s.ReplicaMember, s.ExpectedReplicaNativeId),
            ReplicaOfStep s => (s.ReplicaMember, s.ExpectedReplicaRunId),
            DynamicConfigSetStep s => (s.TargetMember, s.ExpectedNativeOrRunId),
            SentinelSetStep s => (s.VoterMember, s.ExpectedVoterMyId),
            SentinelResetStep s => (s.VoterMember, s.ExpectedVoterMyId),
            AclLoadStep s => (s.TargetMember, s.ExpectedNativeOrRunId),
            ControlledClusterFailoverStep s => (s.TargetReplicaMember, s.ExpectedTargetNativeId),
            ControlledSentinelFailoverStep s => (s.CoordinatorVoterMember, s.ExpectedVoterMyId),
            ClusterMigrateSlotsStep s => (s.SourcePrimaryMember, s.ExpectedSourceNativeId),
            _ => throw new ArgumentOutOfRangeException(nameof(step))
        };
        using var session = await Open(member, expected);
        if (session == null) return PreconditionFailed;

        async Task<bool> EpochMatches(long? epoch) => epoch == null || await session.EpochAsync() == epoch;
        switch (step)
        {
            case ClusterMeetStep s:
                if (!Equals(snapshot.Members.GetValueOrDefault(s.PeerMember)?.PodIp, s.PeerNumericIp)) return PreconditionFailed;
                await SendAsync(cursor, () => session.ClusterMeetAsync(s.PeerNumericIp.ToString(), s.PeerPort));
                break;
            case ClusterAddSlotsRangeStep s:
                var missing = Slots(s.SlotRanges);
                if (snapshot.Cluster is not { ConflictingSlots.Count: 0, Migrations.Count: 0 } cluster ||
                    missing.Count == 0 || !missing.IsSubsetOf(Slots(cluster.UnassignedSlotRanges)) ||
                    cluster.SlotsByNativeId.Values.Any(r => missing.Overlaps(Slots(r))) ||
                    (await session.ClusterNodesAsync()).Any(n => missing.Overlaps(Slots(n.Slots)))) return PreconditionFailed;
                await SendAsync(cursor, () => session.ClusterAddSlotsRangeAsync(s.SlotRanges));
                break;
            case ClusterReplicateStep s:
                if (!(await session.ClusterNodesAsync()).Any(n => n.Id == snapshot.Members[member].Live!.NativeId && n.Slots.Count == 0) ||
                    snapshot.Members.GetValueOrDefault(s.PrimaryMember)?.Live?.NativeId != s.ExpectedPrimaryNativeId)
                    return PreconditionFailed;
                await SendAsync(cursor, () => session.ClusterReplicateAsync(s.ExpectedPrimaryNativeId));
                break;
            case ReplicaOfStep s:
                var replica = snapshot.Members[member];
                if (snapshot.Sentinel is not { } topology || s.PrimaryEndpoint is not { Port: ValkeyConfigRenderer.DataPort } upstream ||
                    upstream.Host == replica.PodAddress || await session.LoadingAsync()) return PreconditionFailed;
                if (topology.AttachmentPrimary is not { } leader || leader.PodAddress != upstream.Host ||
                    !TopologyHealth.ReadyPrimary(leader)) return PreconditionFailed;
                async Task<bool> HistoryMatches(string expectedRole, long? expectedOffset)
                {
                    using var owner = await Open(leader.Name, leader.Live!.RunId);
                    return owner != null && !await owner.LoadingAsync() &&
                        await owner.ReplicationAsync() is { Role: "master" } history &&
                        await session.ReplicationAsync() is { ConnectedReplicas: 0 } current &&
                        current.Role == expectedRole && (expectedOffset == null || current.PrimaryOffset == expectedOffset) &&
                        history.ContainsHistoryOf(current);
                }
                var role = await session.RoleAsync();
                if (role is RoleInfo.Primary { Replicas.Count: 0 } standalone && snapshot.IsUnattached(replica) &&
                    replica.Live!.ReplicationOffset is Observation<long>.Known observed && standalone.Offset == observed.Value)
                {
                    if (standalone.Offset == 0)
                    {
                        using var owner = await Open(leader.Name, leader.Live!.RunId);
                        if (owner == null || await owner.LoadingAsync() || await owner.RoleAsync() is not RoleInfo.Primary ||
                            !await session.KeyspaceEmptyAsync()) return PreconditionFailed;
                    }
                    else if (!await HistoryMatches("master", observed.Value)) return PreconditionFailed;
                }
                else if (role is not RoleInfo.Replica follower || replica.Live!.Role != ObservedNodeRole.Replica ||
                    follower.PrimaryEndpoint != replica.Live.PrimaryEndpoint ||
                    follower.PrimaryEndpoint != upstream && !await HistoryMatches("slave", null)) return PreconditionFailed;
                await SendAsync(cursor, () => session.ReplicaOfAsync(upstream));
                // Persist replica mode on the writable config so AOF reloads
                // don't expose the previous copy as an independent primary.
                if (s.RewriteConfig)
                    await SendAsync(cursor, session.ConfigRewriteAsync);
                break;
            case DynamicConfigSetStep s:
                foreach (var (key, value) in s.Directives) await SendAsync(cursor, () => session.ConfigSetAsync(key, value));
                if (s.RewriteConfig) await SendAsync(cursor, () => session.ConfigRewriteAsync());
                break;
            case SentinelSetStep s:
                await SendAsync(cursor, () => session.SentinelSetAsync(s.PrimaryName, s.Directives));
                if (s.FlushConfig) await SendAsync(cursor, () => session.SentinelFlushConfigAsync());
                break;
            case SentinelResetStep s:
                await SendAsync(cursor, () => session.SentinelResetAsync(s.PrimaryName));
                break;
            case AclLoadStep:
                await SendAsync(cursor, () => session.AclLoadAsync());
                break;
            case ControlledClusterFailoverStep s:
                if (await session.RoleAsync() is not RoleInfo.Replica || await session.LoadingAsync() ||
                    !await EpochMatches(s.ExpectedEpoch) || !(await session.ClusterNodesAsync()).Any(n =>
                        n.Id == s.ExpectedTargetNativeId && n.PrimaryId == s.ExpectedPrimaryNativeId)) return PreconditionFailed;
                await SendAsync(cursor, () => session.ClusterFailoverAsync());
                return AwaitingObservation;
            case ControlledSentinelFailoverStep s:
                if (await session.TiltAsync() != false ||
                    await session.SentinelGetMasterAddrByNameAsync(s.PrimaryName) is not { Port: ValkeyConfigRenderer.DataPort } primary ||
                    !IPAddress.TryParse(primary.Host, out var ip) ||
                    !ip.Equals(snapshot.Members.GetValueOrDefault(s.CurrentPrimaryMember)?.PodIp)) return PreconditionFailed;
                await SendAsync(cursor, () => session.SentinelFailoverCoordinatedAsync(s.PrimaryName));
                return AwaitingObservation;
            case ClusterMigrateSlotsStep s:
                if (await session.RoleAsync() is not RoleInfo.Primary || await session.LoadingAsync() ||
                    !await EpochMatches(s.ExpectedEpoch)) return PreconditionFailed;
                return await MigrateAsync(cursor, session, s);
        }
        return Succeeded;
    }

    internal async Task<ExecutionStatus> PersistReplicaConfigAsync(Cursor cursor, ExecutionSnapshot snapshot,
        ReplicaOfStep attachment, InternalCredentialBundle credentials, CancellationToken ct)
    {
        try
        {
            if (!await cursor.IsCurrentAsync(ct, apiReader)) return PreconditionFailed;
            var member = snapshot.Members[attachment.ReplicaMember];
            using var session = await VerifiedSessionAsync(snapshot, member, attachment.ExpectedReplicaRunId, credentials, ct);
            if (session == null || await session.LoadingAsync() ||
                await session.RoleAsync() is not RoleInfo.Replica { State: "connected" } replica ||
                replica.PrimaryEndpoint != attachment.PrimaryEndpoint) return PreconditionFailed;
            // Preflight may have consumed the rest of the original dispatch window.
            ct.ThrowIfCancellationRequested();
            if (cursor.Active?.DeadlineAt is not { } deadline || deadline <= state.Now.UtcDateTime)
                return AwaitingObservation;
            await SendAsync(cursor, session.ConfigRewriteAsync);
            return Succeeded;
        }
        catch (Exception e) when (!cursor.MutationStarted &&
            (e is Resp3ServerException || OperationStateMachine.IsTransportFailure(e)))
        {
            ct.ThrowIfCancellationRequested();
            return AwaitingObservation;
        }
    }

    private static HashSet<int> Slots(IEnumerable<SlotRange> ranges) =>
        ranges.SelectMany(r => Enumerable.Range(r.Start, r.End - r.Start + 1)).ToHashSet();

    private static async Task<ExecutionStatus> MigrateAsync(Cursor cursor, IValkeyExecutionSession session, ClusterMigrateSlotsStep step)
    {
        var requested = Slots(step.SlotRanges);
        var stale = new List<SlotMigration>();
        foreach (var migration in await session.ClusterGetSlotMigrationsAsync())
        {
            switch (migration.State.ToLowerInvariant())
            {
                case "completed" or "success": continue;
                case "failed" or "cancelled" or "canceled" or "aborted":
                    if (migration.SourceNode == step.ExpectedSourceNativeId) stale.Add(migration);
                    continue;
                default:
                    return migration.SourceNode == step.ExpectedSourceNativeId && migration.TargetNode == step.ExpectedTargetNativeId &&
                        requested.SetEquals(Slots(migration.SlotRanges)) ? AwaitingObservation : PreconditionFailed;
            }
        }
        var nodes = await session.ClusterNodesAsync();
        var source = nodes.SingleOrDefault(n => n.Id == step.ExpectedSourceNativeId);
        if (source == null || requested.Count == 0) return PreconditionFailed;
        foreach (var migration in stale) requested.UnionWith(Slots(migration.SlotRanges));
        if (!requested.IsSubsetOf(Slots(source.Slots)) ||
            nodes.Any(n => n.Id != source.Id && requested.Overlaps(Slots(n.Slots)))) return PreconditionFailed;
        if (stale.Count > 0) await SendAsync(cursor, () => session.ClusterCancelSlotMigrationsAsync());
        await SendAsync(cursor, () => session.ClusterMigrateSlotsAsync(step.SlotRanges, step.ExpectedTargetNativeId));
        return AwaitingObservation;
    }
}
