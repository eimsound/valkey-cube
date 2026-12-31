using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Planning;

internal static class Topology
{
    public static readonly DateTimeOffset Now = DateTimeOffset.UnixEpoch.AddDays(100);
    public static readonly ObservedArtifacts Artifacts = new("acl", "tls",
        new Observation<CertificateIdentity>.Unknown("disabled"), [], []);
    public static ObservedServiceSelectors PublishedCore(ObservedMember replica) => new(true, MemberRole.Replica)
    {
        ReadyReadEndpoints = new HashSet<(string, string, string)> { (replica.Name, replica.PodUid!, replica.PodAddress!) }
    };

    public static Observation<T> Known<T>(T value) => new Observation<T>.Known(value);
    public static Observation<T> Unknown<T>() => new Observation<T>.Unknown("no evidence");
    public static ObservedNodeRuntime Runtime(this ObservedMember member) =>
        ((Observation<ObservedNodeRuntime>.Known)member.Runtime).Value;
    public static ObservedMember With(this ObservedMember m, ObservedNodeRuntime live) => m with { Runtime = Known(live) };
    public static string Address(int? shard, int member) => $"10.0.{shard ?? 0}.{member + 1}";
    public static ObservedMember Node(int? shard, int id, MemberTier tier = MemberTier.Core, int primary = 0)
    {
        var role = tier switch
        {
            MemberTier.Reader => MemberRole.Reader,
            MemberTier.Sentinel => MemberRole.Sentinel,
            _ => id == primary ? MemberRole.Primary : MemberRole.Replica
        };
        var names = new WorkloadNaming(shard.HasValue ? ValkeyTargetKinds.ValkeyCluster : ValkeyTargetKinds.ValkeySentinel, "db");
        var member = new WorkloadMember(role, id, 1, shard);
        string name = names.Pod(member);
        var address = tier switch
        {
            MemberTier.Reader => $"10.1.0.{id + 1}",
            MemberTier.Sentinel => $"10.2.0.{id + 1}",
            _ => Address(shard, id)
        };
        var upstream = new ValkeyEndpoint(Address(shard, primary), 6379);
        bool voter = tier == MemberTier.Sentinel;
        var live = new ObservedNodeRuntime($"run-{name}", shard.HasValue || voter ? name : null, new(9, 2),
            voter ? ObservedNodeRole.Sentinel : role == MemberRole.Primary ? ObservedNodeRole.Primary : ObservedNodeRole.Replica,
            Known(100L), Known(0L), Known(1L), role is MemberRole.Reader or MemberRole.Replica ? upstream : null,
            "up", false, new(100, 150, 1000), null, OperatorCredentialUsed.Primary,
            new Dictionary<string, ConfigDriftEntry>(), "acl", false, TlsRotationStatus.Converged, null, null,
            voter ? new(false, upstream, upstream, true, [], [], Enumerable.Range(0, 3).Where(i => i != id)
                .Select(i => new ValkeyEndpoint($"10.2.0.{i + 1}", ValkeyConfigRenderer.SentinelPort)).ToArray()) : null, "ok", new HashSet<string>());
        return new(name, tier, shard, id, 1, live.NativeId, "pod-" + name, "pvc-" + name, ObjectPresence.Present,
            "pod-" + name, "1", "Running", address, true, false, null, Known($"z{((shard ?? 0) + id) % 3}"),
            role.ToString().ToLowerInvariant(), false, "image", null, false, false, names.Pvc(member),
            ObjectPresence.Present, "pvc-" + name, true, "Bound", Known(live))
        { Serving = !voter };
    }

    public static ObservedClusterTopology Cluster(int count = 3, int readers = 0, int? allocated = null,
        Func<ObservedMember, ObservedMember>? edit = null, int? promotedShard = null)
    {
        var groups = new List<ObservedClusterShard>();
        var ledger = new Dictionary<string, IReadOnlyList<SlotRange>>();
        int n = allocated ?? count;
        var ids = new HashSet<string>();
        ObservedMember Build(ObservedMember m)
        {
            ids.Add(m.Name);
            var result = m.With(m.Runtime() with { KnownClusterNodeIds = ids });
            return edit?.Invoke(result) ?? result;
        }
        int start = 0;
        for (int i = 0; i < count; i++)
        {
            int primary = promotedShard == i ? 1 : 0;
            var members = Enumerable.Range(0, 2).Select(j => Build(Node(i, j, primary: primary))).ToArray();
            var name = members[primary].Name;
            if (i < n)
            {
                int end = start + 16384 / n + (i < 16384 % n ? 1 : 0);
                ledger[name] = [new(start, end - 1)];
                start = end;
            }
            groups.Add(new(i, members, Known(name), ledger.GetValueOrDefault(name, [])));
        }
        var pool = Enumerable.Range(0, readers).Select(i => Build(Node(i % count, i + 2, MemberTier.Reader, promotedShard == i % count ? 1 : 0))).ToArray();
        return new(groups, pool, [], [], new HashSet<string>(), start, start == 0 ? [new(0, 16383)] : [],
            [], [], Known(10L), ledger, Artifacts,
            start == 0 ? TopologyHealthVerdict.Unbootstrapped : TopologyHealthVerdict.Healthy, []);
    }

    public static ObservedSentinelTopology Sentinel(int primary = 0, Func<ObservedMember, ObservedMember>? edit = null)
    {
        ObservedMember Build(ObservedMember m) => edit?.Invoke(m) ?? m;
        var data = Enumerable.Range(0, 3).Select(i => Build(Node(null, i, primary: primary))).ToArray();
        var voters = Enumerable.Range(0, 3).Select(i => Build(Node(null, i, MemberTier.Sentinel, primary))).ToArray();
        return new(data, [], voters, [], [], Known(data[primary].Name), Artifacts, TopologyHealthVerdict.Healthy, []);
    }

    public static PlanDecision Plan(ObservedClusterTopology snapshot, ValkeyClusterSpec? spec = null,
        PlanningPolicyContext? policy = null, ValkeyClusterStatus? status = null) =>
        ClusterPlanner.Plan("db", spec ?? new(), status, snapshot, Now, policy ?? new());
    public static PlanDecision Plan(ObservedSentinelTopology snapshot, ValkeySentinelSpec? spec = null,
        PlanningPolicyContext? policy = null, ValkeySentinelStatus? status = null) =>
        SentinelPlanner.Plan("db", spec ?? new(), status, snapshot, Now, policy ?? new());
    public static TransitionPlan Execute(PlanDecision decision, string kind)
    {
        var plan = Assert.IsType<PlanDecision.Execute>(decision).Plan;
        Assert.Equal(kind, plan.OperationKind);
        Assert.NotEmpty(plan.Steps);
        return plan;
    }
    public static T Single<T>(this TransitionPlan plan) where T : TransitionStep => Assert.Single(plan.Steps.OfType<T>());
    public static PlanDecision.Blocked Blocked(PlanDecision decision, PlanBlockKind kind)
    {
        var result = Assert.IsType<PlanDecision.Blocked>(decision);
        Assert.Equal(kind, result.Kind);
        return result;
    }
}
