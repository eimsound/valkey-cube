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
        using var desired = new DesiredArtifacts(target);
        await desired.ReadAsync(reader, ct);
        var inventory = await new KubernetesInventoryReader(reader, target).ReadAsync(records, desired, ct);
        using var capacity = new SemaphoreSlim(options.MaxConcurrentProbes, options.MaxConcurrentProbes);
        var live = probe ?? new LiveValkeyNodeProbe(options);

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
            return probe == null ? await live.ProbeAsync(request, ct) :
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
            v.Replicas.Select(r => r.Endpoint).ToImmutableArray(), v.Sentinels.Select(s => s.Endpoint).ToImmutableArray()) : null;
        return new(node.Server.RunId, node.NativeId, node.Server.Version, role,
            Metric(offset, "No replication offset"), Metric(lag, "No matching offsets"),
            Metric(ack, "No primary acknowledgement"), replica?.PrimaryEndpoint, node.Replication?.PrimaryLinkStatus,
            node.Replication?.SyncInProgress, node.Memory, node.Persistence, node.Credential,
            Drift(node, target), node.AclDigest, desired.AclDrifted(member.Tier == MemberTier.Sentinel, node),
            desired.Rotation(node), node.RemoteCertificate, node.Tls, vote);
    }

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
            foreach (var rule in ValkeyConfigSchema.AllowedDataDirectives.Values)
            {
                if (rule.MergeKind != ValkeyConfigMergeKind.DynamicScalar) continue;
                var actual = node.Config.GetValueOrDefault(rule.Name);
                if (actual == null && !config.ContainsKey(rule.Name)) continue;
                var expected = config.GetValueOrDefault(rule.Name, rule.DefaultValue92);
                if (actual != null && Equivalent(rule.Name, actual, expected)) continue;
                drift[rule.Name] = new(actual, expected);
            }
        }
        return drift.ToImmutable();
    }

    // CONFIG GET reports byte counts even when managed.conf specifies a unit.
    private static bool Equivalent(string key, string actual, string expected)
    {
        if (key == "notify-keyspace-events") return actual == expected;
        if (actual.Equals(expected, StringComparison.OrdinalIgnoreCase)) return true;
        if (key is not ("maxmemory" or "active-defrag-ignore-bytes" or "repl-backlog-size" or "auto-aof-rewrite-min-size"))
            return false;
        var digits = expected.TakeWhile(char.IsAsciiDigit).Count();
        if (!long.TryParse(expected.AsSpan(0, digits), out var value)) return false;
        var multiplier = expected[digits..].ToLowerInvariant() switch
        {
            "k" => 1000,
            "kb" => 1024,
            "m" => 1000000,
            "mb" => 1048576,
            "g" => 1000000000,
            "gb" => 1073741824,
            _ => 1
        };
        return long.TryParse(actual, out var bytes) && bytes == (decimal)value * multiplier;
    }
}
