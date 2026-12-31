using System.Net;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using Xunit;

namespace ValkeyCube.Tests.Observation;

public sealed class ColdRestartEvidenceTests
{
    private static string Id(int i) => (i + 1).ToString("x40");
    private static ClusterNodeAddress Address(int i, int subnet = 0) =>
        new(IPAddress.Parse($"10.0.{subnet}.{i + 1}"), 6379, 16379);
    private static readonly ColdRestartMember[] Members =
        [new("a", Id(0), null), new("b", Id(1), null), new("c", Id(2), Id(0))];

    private static ColdRestartPod Pod(int i, int subnet = 0)
    {
        ValkeyEndpoint Endpoint(int index) => Address(index, subnet).Endpoint;
        ClusterNode Node(int index, params SlotRange[] slots) => new(Id(index), $"{Endpoint(index).Host}:6379@16379",
            index == i ? ["myself", index == 2 ? "slave" : "master"] : [index == 2 ? "slave" : "master"],
            Members[index].PrimaryId, index == 1 ? 2 : 1, "connected", slots, []);
        ShardNode Peer(int index) => new(Id(index), index == 2 ? "replica" : "master", Endpoint(index).Host, 6379,
            null, "online", 100, Endpoint(index).Host, null);
        var info = new ClusterInfo("ok", 16384, 16384, 0, 4, new Dictionary<string, string>
        {
            ["cluster_known_nodes"] = "3",
            ["cluster_size"] = "2",
            ["cluster_config_save_status"] = "ok",
            ["cluster_my_epoch"] = i == 1 ? "2" : "1",
            ["cluster_slots_pfail"] = "0",
            ["cluster_nodes_fail"] = "0",
            ["cluster_nodes_pfail"] = "0"
        });
        SlotRange first = new(0, 8191), second = new(8192, 16383);
        var view = new ClusterReadings(info, [Node(0, first), Node(1, second), Node(2)],
            [new(Id(3), [first], [Peer(0), Peer(2)]), new(Id(4), [second], [Peer(1)])], []);
        RoleInfo role = i == 2 ? new RoleInfo.Replica(Endpoint(0), "connected", 100) :
            new RoleInfo.Primary(100, i == 0 ? [new(Endpoint(2), 100)] : []);
        ReplicationInfo replication = i == 2 ? new("slave", Id(5), 100, 100, "up", 0, false, Endpoint(0), 0, null, []) :
            new("master", Id(5 + i), 100, null, null, i == 0 ? 1 : 0, null, null, null, null,
                i == 0 ? [new(Endpoint(2), "online", 100, 0)] : []);
        Version version = new(9, 2, 2);
        return new(Members[i].Pod, Address(i, subnet), new(new("valkey", version, i, "cluster", null),
            new(version, Id(i), "cluster", 50), role, OperatorCredentialUsed.Primary, "digest",
            new Dictionary<string, AclUserInfo?>(), new Dictionary<string, string>(), Id(i), replication,
            Persistence: new(false, true, false, false, "ok", "ok"), Cluster: view));
    }

    private static T Known<T>(Observation<T> result) => Assert.IsType<Observation<T>.Known>(result).Value;
    private static ColdRestartBaseline Baseline() => Known(ColdRestartEvidence.Capture(Members, [Pod(0), Pod(1), Pod(2)]));
    private static ColdRestartPod WithView(ColdRestartPod pod, ClusterReadings view) =>
        pod with { Readings = pod.Readings with { Cluster = view } };

    [Fact]
    public void IsolatedMyselfAndPeersMayStillAdvertiseTheirOriginalIps()
    {
        var baseline = Baseline();
        var pods = Members.Select((_, i) =>
        {
            var pod = Pod(i);
            var r = pod.Readings;
            var replication = r.Replication!;
            pod = pod with
            {
                Readings = i == 2 ? r with
                {
                    Role = new RoleInfo.Replica(Address(0).Endpoint, "connect", null),
                    Replication = replication with { PrimaryLinkStatus = "down" }
                } : r with
                {
                    Role = new RoleInfo.Primary(100, []),
                    Replication = replication with { ConnectedReplicas = 0, ConnectedReplicaPeers = [] }
                }
            };
            var view = r.Cluster!;
            var nodes = view.Nodes.Select(n => n.Id == Id(i) ? n : n with
            { Flags = [.. n.Flags, "fail?"], LinkState = "disconnected" }).ToArray();
            return WithView(pod with { Address = Address(i, 1) }, view with
            { Nodes = nodes, Info = view.Info with { State = "fail", SlotsOk = 0, SlotsFail = 16384 } });
        }).ToArray();
        var evidence = Known(ColdRestartEvidence.Verify(baseline, pods.Reverse().ToArray()));
        Assert.False(evidence.Converged);
        var pair = Assert.IsType<ColdRestartMeet>(evidence.NextMeet);
        Assert.Equal(new ColdRestartNode(Members[0], Address(0, 1)), pair.Source);
        Assert.Equal(new ColdRestartNode(Members[1], Address(1, 1)), pair.Target);
        Assert.False(evidence.Confirms(pair));
        var final = Known(ColdRestartEvidence.Verify(baseline, [Pod(0, 1), Pod(1, 1), Pod(2, 1)]));
        Assert.True(final.Confirms(pair));
        Assert.False(final.Confirms(pair with { Target = baseline.Nodes[1] }));
        Assert.True(final.Converged);
        Assert.Null(final.NextMeet);
    }

    [Fact]
    public void MeetOkWithOneDisconnectedDirectionIsUnconfirmedEvenWhenInfoIsOk()
    {
        var baseline = Baseline();
        var pod = Pod(1);
        var view = pod.Readings.Cluster!;
        var pair = new ColdRestartMeet(baseline.Nodes[0], baseline.Nodes[1]);
        var oneWay = WithView(pod, view with
        { Nodes = [view.Nodes[0] with { LinkState = "disconnected" }, .. view.Nodes.Skip(1)] });
        var status = Known(ColdRestartEvidence.Verify(baseline, [Pod(0), oneWay, Pod(2)]));
        Assert.False(status.Confirms(pair));
        Assert.False(status.Converged);
        // A connected path already exists through c. Wait for gossip.
        Assert.Null(status.NextMeet);
    }

    [Fact]
    public void EveryPodMustIndependentlyProveTheEntirePartitionAndMembership()
    {
        var baseline = Baseline();
        var pod = Pod(2);
        var view = pod.Readings.Cluster!;
        var a = view.Nodes[0];
        var b = view.Nodes[1];
        var c = view.Nodes[2];
        var shard = view.Shards[0];
        var other = view.Shards[1];
        void Reject(ClusterReadings bad)
        {
            ColdRestartPod[] pods = [Pod(0), Pod(1), WithView(pod, bad)];
            Assert.IsType<Observation<ColdRestartEvidence>.Unknown>(ColdRestartEvidence.Verify(baseline, pods));
            Assert.IsType<Observation<ColdRestartBaseline>.Unknown>(ColdRestartEvidence.Capture(Members, pods));
        }
        Reject(view with { Nodes = [a, c] });
        Reject(view with { Nodes = [a, b, c, a] });
        Reject(view with { Nodes = [a with { Flags = ["myself", "master"] }, b, c] });
        Reject(view with { Nodes = [a with { Id = Id(9) }, b, c] });
        Reject(view with { Nodes = [a, b, c with { PrimaryId = b.Id }] });
        Reject(view with { Nodes = [a, b, c with { Flags = ["master", "myself"], PrimaryId = null }] });
        Reject(view with { Nodes = [a with { Slots = [new(0, 8192)] }, b, c] });
        Reject(view with { Nodes = [a with { Slots = [new(0, 8190)] }, b, c] });
        Reject(view with { Nodes = [a with { Transitions = ["[1->-peer]"] }, b, c] });
        Reject(view with { Nodes = [a with { Address = "10.0.0.1:6379@16380" }, b, c] });
        Reject(view with { Nodes = [a with { Address = "10.0.0.9:6379@16379" }, b, c] });
        Reject(view with { Shards = [shard] });
        Reject(view with { Shards = [shard with { Slots = [new(1, 8191)] }, other] });
        Reject(view with { Shards = [shard with { Nodes = [shard.Nodes[0], shard.Nodes[1] with { Id = Id(9) }] }, other] });
        Reject(view with { Shards = [shard with { Nodes = [shard.Nodes[0], shard.Nodes[1] with { Role = "master" }] }, other] });
        Reject(view with { Migrations = [new("move", "import", [new(0, 1)], null, null, "running", null, new Dictionary<string, string>())] });
        Reject(view with { Nodes = [a with { Epoch = 3 }, b, c] });
        Reject(view with { Info = view.Info with { CurrentEpoch = 5 } });
        Reject(view with { Info = view.Info with { SlotsAssigned = 16383 } });
        Reject(view with { Info = view.Info with { Fields = new Dictionary<string, string>(view.Info.Fields) { ["cluster_slots_pfail"] = "1" } } });
        // An internally consistent fork in one observer must not win by epoch.
        Reject(view with
        {
            Nodes = [a with { Slots = b.Slots }, b with { Slots = a.Slots, Epoch = 3 }, c],
            Shards = [shard with { Slots = other.Slots }, other with { Slots = shard.Slots }]
        });
    }

    [Fact]
    public void UnanimityDoesNotPermitRegressionOrAnInvalidBaseline()
    {
        ColdRestartPod[] pods = [Pod(0), Pod(1), Pod(2)];
        var baseline = Baseline();
        var owner = baseline.Owners[0];
        void Reject(ColdRestartBaseline bad) =>
            Assert.IsType<Observation<ColdRestartEvidence>.Unknown>(ColdRestartEvidence.Verify(bad, pods));
        Reject(baseline with { CurrentEpoch = 5 });
        Reject(baseline with { Owners = [owner with { ConfigEpoch = 3 }, baseline.Owners[1]] });
        Reject(baseline with { Owners = [owner with { Slots = [new(0, 8192)] }, baseline.Owners[1]] });
        Reject(baseline with { Nodes = [baseline.Nodes[0], baseline.Nodes[0], baseline.Nodes[2]] });
        Assert.IsType<Observation<ColdRestartEvidence>.Unknown>(ColdRestartEvidence.Verify(baseline, pods[..2]));
    }

    [Fact]
    public void WrongIdPromotionMissingEvidenceAndUnhealthyPersistenceBlockMeet()
    {
        var baseline = Baseline();
        var replica = Pod(2);
        var r = replica.Readings;
        void Reject(NodeReadings bad) => Assert.IsType<Observation<ColdRestartEvidence>.Unknown>(
            ColdRestartEvidence.Verify(baseline, [Pod(0), Pod(1), replica with { Readings = bad }]));
        Reject(r with { NativeId = Id(1) });
        Reject(r with { Role = new RoleInfo.Primary(100, []) });
        Reject(r with { Replication = null });
        Reject(r with { Replication = r.Replication! with { PrimaryEndpoint = Address(1).Endpoint } });
        Reject(r with { Cluster = null });
        Reject(r with { Persistence = null });
        Reject(r with { Persistence = r.Persistence! with { Loading = true } });
        Reject(r with { Persistence = r.Persistence! with { LastAofWriteStatus = "err" } });
    }

    [Fact]
    public void ConnectedMeshStillRequiresReplicationHistoryOffsetsAndHealth()
    {
        var baseline = Baseline();
        var replica = Pod(2);
        var r = replica.Readings;
        void Pending(NodeReadings reading)
        {
            ColdRestartPod[] pods = [Pod(0), Pod(1), replica with { Readings = reading }];
            var evidence = Known(ColdRestartEvidence.Verify(baseline, pods));
            Assert.Null(evidence.NextMeet);
            Assert.False(evidence.Converged);
            Assert.IsType<Observation<ColdRestartBaseline>.Unknown>(ColdRestartEvidence.Capture(Members, pods));
        }
        Pending(r with { Replication = r.Replication! with { ReplicaOffset = 99 } });
        Pending(r with { Replication = r.Replication! with { ReplicationId = Id(8) } });
        Pending(r with { Replication = r.Replication! with { SyncInProgress = true } });
        Pending(r with { Role = new RoleInfo.Replica(Address(0).Endpoint, "connect", null) });
        var view = r.Cluster!;
        Pending(r with { Cluster = view with { Info = view.Info with { State = "fail" } } });
        Pending(r with { Cluster = view with { Nodes = [view.Nodes[0] with { Flags = ["master", "fail"] }, .. view.Nodes.Skip(1)] } });
    }
}
