using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

[Collection("Topology status")]
public sealed class ClusterPodLossTests
{
    private static async Task<ValkeyMemberRecord> LosePrimary(TopologyFixture f)
    {
        await f.Bootstrap();
        var old = (await f.Cluster()).Status!.Members!.Single(m => m.ShardId == 0 && m.ObservedRole == "Primary");
        await f.Client.DeleteAsync(await f.Client.GetAsync<V1Pod>(new("ns", old.Name)));
        return old;
    }

    // Valkey 9.2 keeps the failed master in SHARDS. Even its NODES link can still say connected.
    private static ClusterReadings Promoted(int observer, ClusterReadings view)
    {
        var nodes = view.Nodes.ToArray();
        nodes[0] = nodes[0] with { Flags = ["master", "fail"], PrimaryId = null, Epoch = 1 };
        nodes[1] = nodes[1] with { Epoch = 6 };
        nodes[observer] = nodes[observer] with { Flags = ["myself", .. nodes[observer].Flags] };
        var shards = nodes.Chunk(2).Select(pair => new ClusterShard(pair[0].Id, pair.Single(n => n.Slots.Count > 0).Slots,
            pair.Select(n => new ShardNode(n.Id, n.PrimaryId == null ? "master" : "replica",
                n.Address, null, 6379, n.Flags.Contains("fail") ? "fail" : "online", 58181, n.Address, null)).ToArray())).ToArray();
        return view with { Nodes = nodes, Shards = shards };
    }

    private static async Task<ExecutionSnapshot> Observe(TopologyFixture f)
    {
        var root = await f.Cluster();
        return new(root, await new ClusterObserver(f.Client, f).ObserveAsync(root));
    }

    [Fact]
    public async Task WaitsForPromotionThenRecreatesOnlyTheMissingPodWithItsOriginalVolumeAndIdentity()
    {
        using var f = new TopologyFixture();
        var old = await LosePrimary(f);
        var commands = f.Wire.Sent.ToArray();
        var volume = await f.Client.GetAsync<V1PersistentVolumeClaim>(new("ns", old.PvcName!));
        await f.Turn();
        Assert.Equal("Degraded", (await f.Cluster()).Status!.Phase);
        Assert.Equal(5, (await f.Client.ListAsync<V1Pod>()).Count);

        f.PromoteReplica();
        // ROLE can change before views converge. Status retains the missing member's
        // last role, so both members can be recorded as Primary on the next pass.
        f.ClusterView = (i, view) => Promoted(i, view) with { Info = view.Info with { State = "fail" } };
        await f.Turn();
        Assert.Equal(5, (await f.Client.ListAsync<V1Pod>()).Count);
        Assert.Equal(2, (await f.Cluster()).Status!.Members!.Count(m => m.ShardId == 0 && m.ObservedRole == "Primary"));

        f.ClusterView = Promoted;
        var snapshot = await Observe(f);
        var cluster = snapshot.Cluster!;
        Assert.Equal(16384, cluster.AssignedSlotCount);
        Assert.Equal(TopologyHealthVerdict.Degraded, cluster.Health);
        Assert.Empty(cluster.StaleClusterNodeIds);
        var leader = Assert.IsType<Observation<string>.Known>(cluster.Shards[0].PrimaryMember).Value;
        Assert.Equal("db-vkc-s0-1", leader);
        var plan = Assert.IsType<PlanDecision.Execute>(snapshot.Plan(f.Clock.GetUtcNow(), new())).Plan;
        Assert.Equal("ConfigSync", plan.OperationKind);
        var ensure = Assert.Single(plan.Steps.OfType<EnsureMemberStep>());
        Assert.Equal(new WorkloadMember(MemberRole.Replica, old.MemberId!.Value, old.Incarnation!.Value, 0, old.NativeId), ensure.Member);
        Assert.Null(ensure.ColdRestore);
        Assert.Equal(volume.Metadata.Uid, Assert.Single(ensure.Expectations, e => e.Member == old.Name).PvcUid);

        await f.Turn();
        var pod = await f.Client.GetAsync<V1Pod>(new("ns", old.Name));
        Assert.NotEqual(old.PodUid, pod.Metadata.Uid);
        Assert.Equal("replica", pod.Metadata.Labels[WorkloadLabels.Role]);
        Assert.Equal(old.NativeId, pod.Spec.Containers[0].Env.Single(e => e.Name == "EXPECTED_NATIVE_ID").Value);
        Assert.Equal(old.PvcName, pod.Spec.Volumes.Single(v => v.Name == "data").PersistentVolumeClaim.ClaimName);
        Assert.Null(pod.Spec.InitContainers);
        var claim = await f.Client.GetAsync<V1PersistentVolumeClaim>(new("ns", old.PvcName!));
        Assert.Equal(volume.Metadata.Uid, claim.Metadata.Uid);
        Assert.Equal(volume.Metadata.ResourceVersion, claim.Metadata.ResourceVersion);
        Assert.Equal("Succeeded", (await f.Cluster()).Status!.Operation!.Phase);

        f.ClusterView = null;
        await f.ReadyPods();
        await f.Turn();
        await f.Turn();
        var status = (await f.Cluster()).Status!;
        Assert.Equal(3, status.ReadyShards);
        Assert.Equal("Replica", status.Members!.Single(m => m.Name == old.Name).ObservedRole);
        Assert.Equal("Primary", status.Members!.Single(m => m.Name == leader).ObservedRole);
        Assert.Equal(commands, f.Wire.Sent);
    }

    [Theory]
    [InlineData("two-online")]
    [InlineData("unknown-health")]
    [InlineData("unconfirmed-failure")]
    [InlineData("old-still-claims")]
    [InlineData("no-newer-epoch")]
    [InlineData("owner-disagrees")]
    [InlineData("gossip-only")]
    [InlineData("incomplete")]
    public async Task AmbiguousPromotionCannotRecreatePod(string issue)
    {
        using var f = new TopologyFixture();
        await LosePrimary(f);
        f.PromoteReplica();
        f.ClusterView = (i, view) =>
        {
            var promoted = Promoted(i, view);
            if (i != 1) return promoted;
            var nodes = promoted.Nodes.ToArray();
            var shards = promoted.Shards.ToArray();
            var masters = shards[0].Nodes.ToArray();
            switch (issue)
            {
                case "two-online": masters[0] = masters[0] with { Health = "online" }; break;
                case "unknown-health": masters[0] = masters[0] with { Health = "loading" }; break;
                case "unconfirmed-failure": nodes[0] = nodes[0] with { Flags = ["master", "fail?"] }; break;
                case "old-still-claims": nodes[0] = nodes[0] with { Slots = [new(0, 1)] }; break;
                case "no-newer-epoch": nodes[0] = nodes[0] with { Epoch = nodes[1].Epoch }; break;
                case "owner-disagrees": shards[0] = shards[0] with { Slots = [new(0, 5460)] }; break;
                case "gossip-only":
                    nodes[1] = nodes[1] with { Slots = [] };
                    shards[0] = shards[0] with { Slots = [] };
                    break;
                case "incomplete": return promoted with { Info = view.Info with { SlotsOk = 16383 } };
            }
            shards[0] = shards[0] with { Nodes = masters };
            return promoted with { Nodes = nodes, Shards = shards };
        };
        var snapshot = await Observe(f);
        Assert.Equal(TopologyHealthVerdict.Unknown, snapshot.Cluster!.Health);
        var decision = Assert.IsType<PlanDecision.Blocked>(snapshot.Plan(f.Clock.GetUtcNow(), new()));
        Assert.Equal(PlanBlockKind.AmbiguousTopology, decision.Kind);
    }

    [Theory]
    [InlineData("native")]
    [InlineData("volume")]
    public async Task MissingRecordedIdentityCannotBeInferredFromASameNameClaim(string identity)
    {
        using var f = new TopologyFixture();
        var old = await LosePrimary(f);
        var root = await f.Cluster();
        var record = root.Status!.Members!.Single(m => m.Name == old.Name);
        if (identity == "volume") record.PvcUid = null;
        else record.NativeId = null;
        await f.Client.Status().UpdateAsync(root);
        f.PromoteReplica();
        f.ClusterView = Promoted;
        for (int i = 0; i < 2; i++)
        {
            await f.Turn();
            Assert.Equal("RecoveryRequired", (await f.Cluster()).Status!.Phase);
            Assert.Equal(5, (await f.Client.ListAsync<V1Pod>()).Count);
        }
    }

    [Theory]
    [InlineData("missing")]
    [InlineData("replaced")]
    [InlineData("lost")]
    [InlineData("pending")]
    public async Task VolumeLossOrReplacementBlocksBothReplanningAndStaleExecution(string change)
    {
        using var f = new TopologyFixture();
        var old = await LosePrimary(f);
        f.PromoteReplica();
        f.ClusterView = Promoted;
        var snapshot = await Observe(f);
        var stale = Assert.IsType<PlanDecision.Execute>(snapshot.Plan(f.Clock.GetUtcNow(), new())).Plan;
        var claim = await f.Client.GetAsync<V1PersistentVolumeClaim>(new("ns", old.PvcName!));
        if (change is "lost" or "pending")
        {
            claim.Status.Phase = change == "lost" ? "Lost" : "Pending";
            await f.Client.Status().UpdateAsync(claim);
        }
        else
        {
            await f.Client.DeleteAsync(claim);
            if (change == "replaced")
            {
                claim.Metadata = new() { Name = old.PvcName, NamespaceProperty = "ns", Labels = claim.Metadata.Labels };
                await f.Client.CreateAsync(claim);
                claim.Status = new() { Phase = "Bound" };
                await f.Client.Status().UpdateAsync(claim);
                Assert.NotEqual(old.PvcUid, claim.Metadata.Uid);
            }
        }

        var current = await Observe(f);
        Assert.IsType<PlanDecision.Blocked>(current.Plan(f.Clock.GetUtcNow(), new()));
        var executor = new TransitionExecutor(new(f.Client, f.Clock), f.Wire);
        var result = await executor.ExecuteAsync(snapshot, stale, InternalCredentialBundle.FromSecret(await f.Acl()), [], default);
        Assert.Equal(ExecutionStatus.PreconditionFailed, result);
        await f.Turn();
        Assert.Equal(5, (await f.Client.ListAsync<V1Pod>()).Count);
        Assert.Equal(change == "missing" ? 5 : 6, (await f.Client.ListAsync<V1PersistentVolumeClaim>()).Count);
        Assert.Equal(old.PvcUid, (await f.Cluster()).Status!.Members!.Single(m => m.Name == old.Name).PvcUid);
    }
}
