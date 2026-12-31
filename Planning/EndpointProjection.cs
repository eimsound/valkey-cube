using ValkeyCube.Observation;
using ValkeyCube.Workloads;

namespace ValkeyCube.Planning;

internal enum ReadRouteReason
{
    UnsafeTopology, NoVerifiedReplica, AwaitingReadEndpoint, AwaitingReader, AwaitingCoreReplica,
    SwitchingToReaders, SwitchingToCore, ServingReaders, ServingCore
}

internal sealed record ReadRoute(MemberRole Role, ReadRouteReason Reason, bool Available, bool CoreSelectable)
{
    internal bool Converged => Available && Reason is ReadRouteReason.ServingReaders or ReadRouteReason.ServingCore;
}

internal sealed record ReadEndpointIdentity(string PodUid, string Address, string RunId);

// Grants and handoffs use the same evidence. A grant planned in this snapshot
// cannot count as a selectable destination until its labels are observed.
internal sealed record EndpointProjection(IReadOnlyList<SyncRoleLabelStep> Changes, ReadRoute Read)
{
    internal bool ClientPublished { get; init; }
    internal IReadOnlyList<ReadEndpointIdentity> Replacements { get; init; } = [];

    internal static EndpointProjection Plan(ObservedClusterTopology? cluster, ObservedSentinelTopology? sentinel,
        int desiredReaders)
    {
        List<SyncRoleLabelStep> changes = [];
        var health = cluster?.Health ?? sentinel!.Health;
        bool established = health is TopologyHealthVerdict.Healthy or TopologyHealthVerdict.Degraded &&
            cluster?.ConflictingSlots.Count is null or 0 &&
            (sentinel == null || sentinel.ConsensusPrimaryMember is Observation<string>.Known);
        var selectors = (cluster?.Artifacts ?? sentinel!.Artifacts).ServiceSelectors;
        var current = selectors?.ReadRole;
        bool available = false, published = false;
        List<ReadEndpointIdentity> replacements = [];
        bool core = false, reader = false, retiring = false;

        var leader = sentinel?.ConsensusPrimaryMember is Observation<string>.Known elected
            ? sentinel.Core.SingleOrDefault(m => m.Name == elected.Value) : null;
        var owners = cluster?.Shards.ToDictionary(s => s.ShardId, s =>
            s.PrimaryMember is Observation<string>.Known k && s.Slots.Count > 0
                ? s.Members.SingleOrDefault(m => m.Name == k.Value) : null);

        void Project(ObservedMember m, bool surplus)
        {
            if (m is not { PodPresence: ObjectPresence.Present, PodUid: not null } || m.Tier == MemberTier.Sentinel) return;
            var primary = owners == null ? leader : m.ShardId is int id ? owners.GetValueOrDefault(id) : null;
            // Never grant an orphan a new route. Preserve verified readers already
            // in the Service until a later observation confirms the handoff.
            bool retain = surplus && m is { Tier: MemberTier.Reader, Serving: true, CurrentRoleLabel: "reader" } &&
                replacements.Count == 0;
            if (surplus && !retain) primary = null;
            bool serving = established && primary != null &&
                TopologyHealth.ReadyPrimary(primary) && TopologyHealth.Ready(m) &&
                (cluster == null || primary.Live!.ClusterState == "ok" && m.Live!.ClusterState == "ok") &&
                (primary == m || TopologyHealth.Linked(m.Live, primary.PodAddress));
            var role = m.Tier == MemberTier.Reader ? MemberRole.Reader :
                primary == m || cluster != null && primary == null && m.CurrentRoleLabel == "primary"
                    ? MemberRole.Primary : MemberRole.Replica;
            var step = new SyncRoleLabelStep(new(role, m.MemberId, m.Incarnation, m.ShardId, m.Live?.NativeId), serving);
            if (m.Serving != serving || m.CurrentRoleLabel != step.RoleLabel)
                changes.Add(step with { Expectations = [Planner.Expect(m)] });
            else if (serving)
            {
                core |= role == MemberRole.Replica;
                reader |= role == MemberRole.Reader && !surplus;
                retiring |= retain;
                if (!surplus && (cluster != null || primary == m))
                    published |= selectors?.PublishesClient(m, sentinel != null) == true;
                if (role == current && selectors!.Publishes(m))
                {
                    available = true;
                    if (!surplus && role == (desiredReaders > 0 ? MemberRole.Reader : MemberRole.Replica))
                        replacements.Add(new(m.PodUid, m.PodAddress!, m.Live!.RunId));
                }
            }
        }

        var active = cluster != null ? cluster.Shards.SelectMany(s => s.Members).Concat(cluster.Readers)
            : sentinel!.Core.Concat(sentinel.Readers);
        foreach (var m in active) Project(m, false);
        // Decide whether to retain retiring readers only after checking all active core endpoints.
        foreach (var m in cluster?.Orphans ?? sentinel!.Orphans) Project(m, true);

        bool useReaders = desiredReaders > 0 ? reader || retiring : retiring && !core;
        var role = useReaders ? MemberRole.Reader : MemberRole.Replica;
        var reason = role switch
        {
            _ when !established => ReadRouteReason.UnsafeTopology,
            _ when !core && !reader && !retiring => ReadRouteReason.NoVerifiedReplica,
            MemberRole.Reader when current != role => ReadRouteReason.SwitchingToReaders,
            MemberRole.Replica when current != role => ReadRouteReason.SwitchingToCore,
            _ when !available => ReadRouteReason.AwaitingReadEndpoint,
            MemberRole.Reader when desiredReaders == 0 => ReadRouteReason.AwaitingCoreReplica,
            MemberRole.Replica when desiredReaders > 0 => ReadRouteReason.AwaitingReader,
            MemberRole.Reader => ReadRouteReason.ServingReaders,
            _ => ReadRouteReason.ServingCore
        };
        // Withdraw stale routes and demote the previous primary before advertising its successor.
        return new(changes.OrderBy(s => s.Serving).ThenBy(s => s.Member.Role == MemberRole.Primary).ToArray(),
            new(role, reason, available, core))
        {
            ClientPublished = published,
            Replacements = replacements
        };
    }
}
