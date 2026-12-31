using System.Collections.Immutable;
using System.Globalization;
using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

internal sealed record ObservationPass(Inventory Inventory, ObservedArtifacts Artifacts,
    IReadOnlyDictionary<string, NodeReadings> Evidence)
{
    internal static async Task<ObservationPass> RunAsync(IReader reader, WorkloadTarget target,
        IReadOnlyList<ValkeyMemberRecord> records, IValkeyNodeProbe? probe, ObservationOptions options, CancellationToken ct)
    {
        using var desired = new DesiredArtifacts(target, options.ClusterDomain);
        await desired.ReadAsync(reader, ct);
        var inventory = await new KubernetesInventoryReader(reader, target).ReadAsync(records, desired, ct);
        using var ownedProbe = probe == null ? new LiveValkeyNodeProbe(options) : null;
        var live = probe ?? ownedProbe!;
        using var capacity = live is LiveValkeyNodeProbe ? null :
            new SemaphoreSlim(options.MaxConcurrentProbes, options.MaxConcurrentProbes);

        async Task<Observation<NodeReadings>> Read(ObservedMember member)
        {
            if (member.PodPresence != ObjectPresence.Present || member.PvcPresence == ObjectPresence.Conflicting ||
                member.PodIp == null || member.GuardFailure != null || member.PodPhase is "Failed" or "Succeeded")
                return new Observation<NodeReadings>.Unknown("No eligible Pod endpoint");
            if (!desired.CanProbe) return new Observation<NodeReadings>.Unknown("Missing credentials or TLS material");
            var voter = member.Tier == MemberTier.Sentinel;
            var host = WorkloadNaming.PodFqdn(member.Name, voter ? target.Names.SentinelPeers : target.Names.Peers,
                target.Namespace, options.ClusterDomain);
            var request = new ProbeRequest(new(member.PodIp.ToString(), voter ? ValkeyConfigRenderer.SentinelPort : ValkeyConfigRenderer.DataPort),
                voter ? ProbeKind.SentinelVoter : target.Names.IsCluster ? ProbeKind.ClusterData : ProbeKind.SentinelData,
                desired.Credentials!, desired.TlsOptions(host), target.Sentinel?.PrimaryName);
            return capacity == null ? await live.ProbeAsync(request, ct) :
                await ProbeBudget.RunAsync(capacity, options.ProbeTimeout, token => live.ProbeAsync(request, token), ct);
        }

        var results = await Task.WhenAll(inventory.Members.Select(Read));
        ct.ThrowIfCancellationRequested();
        Dictionary<string, NodeReadings> evidence = [];
        for (int i = 0; i < results.Length; i++)
            if (results[i] is Observation<NodeReadings>.Known k) evidence[inventory.Members[i].Name] = k.Value;

        var primaries = inventory.Members.Where(m => evidence.GetValueOrDefault(m.Name)?.Role is RoleInfo.Primary)
            .ToLookup(m => m.PodAddress);
        for (int i = 0; i < results.Length; i++)
        {
            var m = inventory.Members[i];
            Observation<ObservedNodeRuntime> runtime = results[i] switch
            {
                Observation<NodeReadings>.Known k => new Observation<ObservedNodeRuntime>.Known(
                    Runtime(m, k.Value, target, desired, primaries, evidence)),
                Observation<NodeReadings>.Unreachable u => new Observation<ObservedNodeRuntime>.Unreachable(u.Error),
                Observation<NodeReadings>.Unknown u => new Observation<ObservedNodeRuntime>.Unknown(u.Reason),
                _ => throw new InvalidOperationException()
            };
            inventory.Members[i] = m with { Runtime = runtime };
        }
        return new(inventory, desired.Snapshot, evidence);
    }

    private static ObservedNodeRuntime Runtime(ObservedMember member, NodeReadings node, WorkloadTarget target,
        DesiredArtifacts desired, ILookup<string?, ObservedMember> primaries, Dictionary<string, NodeReadings> evidence)
    {
        var replica = node.Role as RoleInfo.Replica;
        var role = node.Role switch
        {
            RoleInfo.Primary => ObservedNodeRole.Primary,
            RoleInfo.Replica => ObservedNodeRole.Replica,
            _ => ObservedNodeRole.Sentinel
        };
        var offset = (node.Role as RoleInfo.Primary)?.Offset ?? replica?.Offset ?? node.Replication?.ReplicaOffset;
        long? lag = null;
        long? ack = null;
        if (replica?.PrimaryEndpoint is { Port: ValkeyConfigRenderer.DataPort } endpoint &&
            primaries[endpoint.Host].ToArray() is [var upstream])
        {
            var primary = evidence[upstream.Name];
            var peer = primary.Replication?.ConnectedReplicaPeers.FirstOrDefault(p =>
                p.Endpoint.Host == member.PodAddress && p.Endpoint.Port == ValkeyConfigRenderer.DataPort);
            ack = peer?.LagSeconds;
            if (primary.Role is RoleInfo.Primary { Offset: >= 0 } p && offset is >= 0)
                lag = Math.Max(0, p.Offset - offset.Value);
        }

        ObservedVote? vote = node.Voter is { } v ? new(node.Sentinel?.Tilt, v.Master.Endpoint, v.Address,
            v.QuorumReply?.StartsWith("OK", StringComparison.Ordinal) == true, v.Master.Flags.ToImmutableArray(),
            v.Replicas.Select(r => r.Endpoint).ToImmutableArray(), v.Sentinels.Select(s => s.Endpoint).ToImmutableArray())
        {
            UnavailableSentinels = v.Sentinels.Where(s => s.Flags.Any(f => f is "s_down" or "o_down" or "disconnected"))
                .Select(s => s.Endpoint).ToImmutableArray()
        } : null;
        return new(node.Server.RunId, node.NativeId, node.Server.Version, role,
            Metric(offset, "No replication offset"), Metric(lag, "No matching offsets"),
            Metric(ack, "No primary acknowledgement"), replica?.PrimaryEndpoint,
            replica is { State: not "connected" } ? "down" : node.Replication?.PrimaryLinkStatus,
            node.Replication?.SyncInProgress, node.Memory, node.Persistence, node.Credential,
            Drift(node, target), node.AclDigest, desired.AclDrifted(member.Tier == MemberTier.Sentinel, node),
            desired.Rotation(node), node.RemoteCertificate, node.Tls, vote, node.Cluster?.Info.State,
            (node.Cluster?.Nodes ?? []).Select(n => n.Id).Where(IsClusterId).ToImmutableSortedSet(StringComparer.Ordinal))
        {
            AclObservedAt = node.AclObservedAt,
            AppendOnlyDrift = member.Tier == MemberTier.Sentinel ? null : AppendOnlyDrift(node, target),
            Replication = node.Replication is { } info ? info with { ConnectedReplicaPeers = info.ConnectedReplicaPeers.ToImmutableArray() } : null,
            KeyspaceEmpty = node.KeyspaceEmpty,
            HasDownstreamReplicas = node.Role is RoleInfo.Primary { Replicas.Count: > 0 }
        };
    }

    private static ConfigDriftEntry? AppendOnlyDrift(NodeReadings node, WorkloadTarget target)
    {
        var enabled = (target.Cluster?.Persistence ?? target.Sentinel!.Persistence).AppendOnly;
        var desired = ValkeyConfigRenderer.YesNo(enabled);
        if (node.Persistence is { } info && info.AofEnabled != enabled)
            return new(ValkeyConfigRenderer.YesNo(info.AofEnabled), desired);
        if (node.Config.TryGetValue("appendonly", out var configured))
            return configured.Equals(desired, StringComparison.OrdinalIgnoreCase) ? null : new(configured, desired);
        return node.Persistence == null ? new(null, desired) : null;
    }

    internal static bool IsClusterId(string id) => id.Length == 40 && id.All(char.IsAsciiHexDigit);

    private static Observation<long> Metric(long? value, string reason) => value is >= 0
        ? new Observation<long>.Known(value.Value) : new Observation<long>.Unknown(reason);

    private static IReadOnlyDictionary<string, ConfigDriftEntry> Drift(NodeReadings node, WorkloadTarget target)
    {
        var drift = ImmutableSortedDictionary.CreateBuilder<string, ConfigDriftEntry>(StringComparer.Ordinal);
        if (node.Voter != null && target.Sentinel is { } spec)
        {
            void Check(string name, int value)
            {
                var expected = value.ToString(CultureInfo.InvariantCulture);
                var actual = node.Voter.Master.Fields.GetValueOrDefault(name);
                if (actual != expected) drift[name] = new(actual, expected);
            }
            Check("down-after-milliseconds", spec.DownAfterMilliseconds);
            Check("failover-timeout", spec.FailoverTimeoutMilliseconds);
            Check("parallel-syncs", spec.ParallelSyncs);
            Check("quorum", spec.Quorum);
        }
        else
        {
            var config = new Dictionary<string, string>(target.Cluster?.Config ?? target.Sentinel?.Config ?? [],
                StringComparer.OrdinalIgnoreCase);
            void Check(string name, string expected)
            {
                var actual = node.Config.GetValueOrDefault(name);
                if (actual == null || !Equivalent(name, actual, expected)) drift[name] = new(actual, expected);
            }

            // CONFIG GET returns both names. Resetting the other spelling would undo the override.
            var aliased = config.Keys.Select(key => ValkeyConfigSchema.AllowedDataDirectives.GetValueOrDefault(key)?.AliasFor)
                .OfType<string>().ToHashSet(StringComparer.OrdinalIgnoreCase);
            foreach (var rule in ValkeyConfigSchema.AllowedDataDirectives.Values)
            {
                if (rule.MergeKind != ValkeyConfigMergeKind.DynamicScalar ||
                    !ValkeyConfigSchema.ManageDataDirective(rule.Name, config)) continue;
                if (rule.AliasFor != null ? !config.ContainsKey(rule.Name) : aliased.Contains(rule.Name)) continue;
                Check(rule.Name, config.GetValueOrDefault(rule.Name, rule.DefaultValue92));
            }

            var persistence = target.Cluster?.Persistence ?? target.Sentinel!.Persistence;
            Check("appendfsync", persistence.AppendFsync);
            Check("save", NormalizeSave(string.Join(' ', persistence.SaveSchedules ?? [])));
            if (target.Tls.Enabled)
                Check("tls-auto-reload-interval", target.Tls.AutoReloadIntervalSeconds.ToString(CultureInfo.InvariantCulture));
        }
        return drift.ToImmutable();
    }

    private static string NormalizeSave(string value) =>
        string.Join(' ', value.Split(' ', StringSplitOptions.RemoveEmptyEntries).Where(part => part != "\"\""));

    private static HashSet<char> EventFlags(string value) => value.Replace("A", "g$lshzxe").ToHashSet();

    // CONFIG GET reports byte counts even when managed.conf specifies a unit.
    private static bool Equivalent(string key, string actual, string expected)
    {
        if (key == "notify-keyspace-events") return EventFlags(actual).SetEquals(EventFlags(expected));
        if (key == "save") return NormalizeSave(actual) == expected;
        if (key is not ("maxmemory" or "active-defrag-ignore-bytes" or "repl-backlog-size" or "auto-aof-rewrite-min-size"))
            return actual.Equals(expected, StringComparison.OrdinalIgnoreCase);
        if (!TryBytes(expected, out var desired) || !TryBytes(actual, out var current)) return false;
        return current == desired;
    }

    internal static bool TryBytes(string text, out decimal bytes)
    {
        bytes = default;
        var digits = text.TakeWhile(char.IsAsciiDigit).Count();
        if (!long.TryParse(text.AsSpan(0, digits), out var value)) return false;
        var multiplier = text[digits..].ToLowerInvariant() switch
        {
            "k" => 1000,
            "kb" => 1024,
            "m" => 1000000,
            "mb" => 1048576,
            "g" => 1000000000,
            "gb" => 1073741824,
            "" or "b" => 1,
            _ => 0
        };
        bytes = (decimal)value * multiplier;
        return multiplier != 0;
    }
}
