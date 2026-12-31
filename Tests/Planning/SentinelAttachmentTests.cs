using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Tests.Execution;
using ValkeyCube.Tests.Observation;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Planning;

public class SentinelAttachmentTests
{
    private static readonly string Original = new('a', 40);
    private static readonly string Elected = new('b', 40);
    private static readonly string Restarted = new('c', 40);

    private static ReplicationInfo History(string current, long offset, string? previous = null, long? next = null) =>
        ValkeyInfo.Parse($"""
            # Replication
            role:master
            connected_slaves:0
            master_replid:{current}
            master_repl_offset:{offset}
            master_replid2:{previous ?? new string('0', 40)}
            second_repl_offset:{next ?? -1}
            """).Replication;

    [Theory]
    [InlineData(100, 101, true)]
    [InlineData(101, 101, false)]
    [InlineData(100, 100, false)]
    [InlineData(100, -1, false)]
    public async Task RestartedRdbNeedsAnUnchangedPrefixOfTheElectedHistory(long offset, long next, bool safe)
    {
        var f = new ObservationFixture(false);
        var target = f.Sentinel;
        target.Spec!.Persistence.AppendOnly = false;
        target.Status = new() { Phase = "Ready", CompletedRestoreUid = "restore", CurrentPrimary = "cache-vks-data-0" };
        string owner = ObservationFixture.Ip(0), peer = ObservationFixture.Ip(1);
        f.Nodes[owner] = f.Nodes[owner] with { Replication = History(Elected, 150, Original, 101) };
        f.Nodes[peer] = f.Nodes[peer] with
        {
            Role = new RoleInfo.Primary(offset, []),
            Replication = History(Restarted, offset, Original, next)
        };
        var observed = await f.ObserveSentinel();
        var decision = SentinelPlanner.Plan("cache", target.Spec, target.Status, observed, Now, new());
        if (!safe)
        {
            Assert.Equal(target.Status.CurrentPrimary, Assert.IsType<Observation<string>.Known>(observed.ConsensusPrimaryMember).Value);
            Assert.Equal(TopologyHealthVerdict.RecoveryRequired, observed.Health);
            Blocked(decision, PlanBlockKind.RecoveryRequired);
            return;
        }
        var attach = Execute(decision, "ConfigSync").Single<ReplicaOfStep>();
        Assert.Equal(owner, attach.PrimaryEndpoint!.Host);
        Assert.True(attach.RewriteConfig);
        Assert.Equal("cache-vks-data-1", attach.ReplicaMember);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OldPrimaryAfterFailoverIsRecheckedOnTheWire(bool advanced)
    {
        var f = new Fixture();
        var live = await f.Client.GetAsync<ValkeySentinel>(Fixture.Key);
        live.Status = new() { CurrentPrimary = "db-vks-data-0", Phase = "Paused" };
        var view = Sentinel(1, m => m.Tier != MemberTier.Core ? m : m.MemberId switch
        {
            0 => m.With(m.Runtime() with
            {
                Role = ObservedNodeRole.Primary,
                PrimaryEndpoint = null,
                Replication = History(Original, 100)
            }),
            1 => m.With(m.Runtime() with { Replication = History(Elected, 100, Original, 101) }),
            _ => m
        });
        var snapshot = new ExecutionSnapshot(live, view);
        var plan = Execute(snapshot.Plan(Now, new()), "ConfigSync");
        var wire = new FakeTransport
        {
            Role = new RoleInfo.Primary(100, []),
            Replication = m => advanced && m.MemberId == 0 ? History(Original, 101) : m.Runtime().Replication!
        };
        var result = await new TransitionExecutor(f.State, wire).ExecuteAsync(snapshot, plan, f.Credentials, [], default);
        Assert.Equal(advanced ? ExecutionStatus.PreconditionFailed : ExecutionStatus.Succeeded, result);
        if (advanced) Assert.Empty(wire.Sent);
        else Assert.Equal(["replicaof 10.0.0.2", "rewrite"], wire.Sent);
    }

    [Fact]
    public void DatabasesRollWaitsForLinksBeforeTheNextEvictionOrSwitch()
    {
        var spec = new ValkeySentinelSpec { Config = new() { ["databases"] = "32" } };
        ObservedSentinelTopology View(bool linked, bool upgraded) => Sentinel(edit: m =>
            m.Tier != MemberTier.Core ? m : (m with { StaticConfigDrifted = m.MemberId == 0 || !upgraded && m.MemberId == 2 })
                .With(m.Runtime() with { SyncInProgress = !linked && m.MemberId == 1 }));
        Blocked(Plan(View(false, false), spec), PlanBlockKind.AwaitingPodReadiness);
        var restart = Execute(Plan(View(true, false), spec), "RollingUpgrade");
        Assert.Equal("db-vks-data-2", restart.Single<EvictMemberPodStep>().MemberName);
        Blocked(Plan(View(false, true), spec), PlanBlockKind.AwaitingPodReadiness);
        Execute(Plan(View(true, true), spec), "RollingUpgrade").Single<ControlledSentinelFailoverStep>();
    }

    [Fact]
    public void EmptyFormerPrimaryRequiresEvidenceOfTheOriginalVolume()
    {
        var view = Sentinel(1, m => m is { Tier: MemberTier.Core, MemberId: 0 }
            ? m.With(m.Runtime() with
            {
                Role = ObservedNodeRole.Primary,
                ReplicationOffset = Known(0L),
                KeyspaceEmpty = true,
                PrimaryEndpoint = null
            }) : m);
        var former = view.Core[0];
        var record = new ValkeyMemberRecord { Name = former.Name, ObservedRole = "Primary", PvcUid = "other" };
        var status = new ValkeySentinelStatus { CurrentPrimary = view.Core[1].Name, Members = [record] };
        Blocked(Plan(view, status: status), PlanBlockKind.AmbiguousTopology);
        record.PvcUid = former.PvcUid;
        Assert.Equal(former.Name, Execute(Plan(view, status: status), "ConfigSync").Single<ReplicaOfStep>().ReplicaMember);
    }

    [Fact]
    public async Task NewReaderAndCoreDuringBackupKeepTheirHistoryAndRequireAllDatabasesEmpty()
    {
        var f = new Fixture(sentinel: new() { DataReplicas = 3, ReadReplicas = 1 });
        var root = await f.Client.GetAsync<ValkeySentinel>(Fixture.Key);
        var view = Sentinel();
        static ObservedMember Joining(ObservedMember m) => m.With(m.Runtime() with
        {
            Role = ObservedNodeRole.Primary,
            PrimaryEndpoint = null,
            ReplicationOffset = Known(0L),
            KeyspaceEmpty = true
        });
        view = view with
        {
            Core = [.. view.Core, Joining(Node(null, 3))],
            Readers = [Joining(Node(null, 4, MemberTier.Reader))]
        };
        var snapshot = new ExecutionSnapshot(root, view);
        var held = snapshot.Plan(Now, new() { ActiveBackupBarrierUid = "backup" });
        if (held is PlanDecision.Execute sync)
            Assert.All(sync.Plan.Steps, step => Assert.IsType<SyncRoleLabelStep>(step));
        else Blocked(held, PlanBlockKind.ActiveBarrier);
        var plan = Execute(snapshot.Plan(Now, new()), "ConfigSync");
        Assert.Equal(2, plan.Steps.OfType<ReplicaOfStep>().Count());
        Assert.All(plan.DesiredMembers.Where(m => m.MemberId >= 3), m => Assert.Null(m.ObservedRole));
        var wire = new FakeTransport
        {
            Role = new RoleInfo.Primary(0, []),
            KeyspaceEmpty = ValkeyInfo.Parse("# Keyspace\r\ndb15:keys=1,expires=0,avg_ttl=0\r\n").KeyspaceEmpty
        };
        var executor = new TransitionExecutor(f.State, wire);
        Assert.Equal(ExecutionStatus.PreconditionFailed, await executor.ExecuteAsync(snapshot, plan, f.Credentials, [], default));
        Assert.Empty(wire.Sent);
        var reader = view.Readers.Single();
        var unsafeReader = reader.With(reader.Runtime() with { KeyspaceEmpty = false });
        Blocked(Plan(view with { Readers = [unsafeReader] }, root.Spec), PlanBlockKind.AmbiguousTopology);
    }
}
