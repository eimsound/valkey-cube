using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Execution;

public class ReplicationEvidenceTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ContradictoryInfoCannotAuthorizeRoutesOrBackup(bool primary)
    {
        var f = new Fixture();
        var view = Sentinel(edit: m => m.Tier != MemberTier.Core || (m.MemberId == 0) != primary ? m :
            m.With(m.Runtime() with
            {
                Replication = new("slave", new string('a', 40), 100, 100, "up", 0, false,
                    new(Address(null, 7), ValkeyConfigRenderer.DataPort), 0, null, [])
            }));
        var labels = EndpointProjection.Plan(null, view, view.Readers.Count).Changes;
        Assert.Equal(primary ? 3 : 2, labels.Count);
        Assert.All(labels, label => Assert.False(label.Serving));
        var coordinator = new PeripheralOperationCoordinator(new(f.State, new FakeTransport()));
        var snapshot = new ExecutionSnapshot(await f.Client.GetAsync<ValkeySentinel>(Fixture.Key), view);
        Assert.Equal(ExecutionStatus.Blocked,
            (await coordinator.AcquireBackupBarrierAsync(snapshot, "backup", false, default)).Status);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ChangingReplicaUpstreamRequiresMatchingHistoryOnTheWire(bool divergent)
    {
        var f = new Fixture();
        var upstream = new ValkeyEndpoint(Address(null, 5), ValkeyConfigRenderer.DataPort);
        ReplicationInfo leader = new("master", new string('a', 40), 100, null, null, 0, null, null, null, null, []);
        var replica = leader with { Role = "slave", PrimaryEndpoint = upstream };
        var view = Sentinel(edit: m => m.Tier != MemberTier.Core ? m : m.MemberId switch
        {
            0 => m.With(m.Runtime() with { Replication = leader }),
            1 => m.With(m.Runtime() with { Replication = replica, PrimaryEndpoint = upstream }),
            _ => m
        });
        var snapshot = new ExecutionSnapshot(await f.Client.GetAsync<ValkeySentinel>(Fixture.Key), view);
        var plan = Execute(snapshot.Plan(Now, new()), "ConfigSync");
        var wire = new FakeTransport
        {
            Replication = m => divergent && m.MemberId == 1
                ? replica with { ReplicationId = new string('b', 40) } : m.Runtime().Replication!
        };
        var result = await new TransitionExecutor(f.State, wire).ExecuteAsync(snapshot, plan, f.Credentials, [], default);
        Assert.Equal(divergent ? ExecutionStatus.PreconditionFailed : ExecutionStatus.Succeeded, result);
        if (divergent) Assert.Empty(wire.Sent);
        else Assert.Equal(["replicaof 10.0.0.1", "rewrite"], wire.Sent);
    }
}
