using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Execution;

public class EndpointWithdrawalTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StaleFirstPodDoesNotPreventRemainingWithdrawalsOrAllowPublication(bool barrierPlan)
    {
        var f = new Fixture();
        var target = (await f.Snapshot(false)).Target;
        var projector = new WorkloadProjector(f.Client, target);
        Task<V1Pod> Pod(int id) => f.Client.GetAsync<V1Pod>(new("ns", Node(null, id).Name));
        var ids = new Dictionary<int, string>();
        for (int id = 0; id < 3; id++)
        {
            var member = new WorkloadMember(id == 0 ? MemberRole.Primary : MemberRole.Replica, id, 1);
            await projector.ApplyMemberAsync(member, f.Credentials, default);
            ids[id] = (await Pod(id)).Metadata.Uid;
            Assert.True(await projector.TrySyncMemberRoleLabelAsync(member, default, true, ids[id]));
        }

        var view = Sentinel(2, m => m.Tier == MemberTier.Sentinel ? m : m with
        {
            PodUid = m.MemberId == 0 ? "previous-uid" : ids[m.MemberId],
            CurrentRoleLabel = m.MemberId == 0 ? "primary" : "replica",
            Runtime = m.MemberId == 2 ? m.Runtime : Unknown<ObservedNodeRuntime>()
        });
        var snapshot = new ExecutionSnapshot(await f.Client.GetAsync<ValkeySentinel>(Fixture.Key), view);
        var executor = new TransitionExecutor(f.State, new FakeTransport());
        var result = barrierPlan
            ? await executor.ExecuteAsync(snapshot, Execute(snapshot.Plan(Now, new() { ActiveBackupBarrierUid = "backup" }),
                "ConfigSync"), f.Credentials, [], default)
            : await executor.ProjectEndpointsAsync(snapshot, default);
        Assert.Equal(ExecutionStatus.PreconditionFailed, result);
        Assert.Equal("primary", (await Pod(0)).Metadata.Labels[WorkloadLabels.Role]);
        Assert.Equal("false", (await Pod(1)).Metadata.Labels[WorkloadLabels.Serving]);
        Assert.Equal("false", (await Pod(2)).Metadata.Labels[WorkloadLabels.Serving]);
        Assert.Equal(WorkloadLabels.PendingRole, (await Pod(2)).Metadata.Labels[WorkloadLabels.Role]);
    }
}
