using System.Text;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Observation.ObservationFixture;

namespace ValkeyCube.Tests.Observation;

public sealed class TopologyTests
{
    private static ObservedNodeRuntime Runtime(ObservedMember m) => Assert.IsType<Observation<ObservedNodeRuntime>.Known>(m.Runtime).Value;

    [Fact]
    public async Task NoEvidenceDiffersFromOutage()
    {
        var f = new ObservationFixture(populate: false);
        var fresh = await f.ObserveCluster();
        Assert.Equal(TopologyHealthVerdict.Unbootstrapped, fresh.Health);
        Assert.Equal(new SlotRange(0, 16383), Assert.Single(fresh.UnassignedSlotRanges));
        Assert.IsType<Observation<long>.Unknown>(fresh.MaxClusterEpoch);
        f.Cluster.Status = new() { Phase = "Ready" };
        Assert.Equal(TopologyHealthVerdict.Unknown, (await f.ObserveCluster()).Health);

        var existing = new ObservationFixture();
        existing.Cluster.Status = new() { Members = [new() { Name = "cache-vkc-s0-0", NativeId = "id0" }] };
        existing.Nodes.Clear();
        Assert.Equal(TopologyHealthVerdict.Unknown, (await existing.ObserveCluster()).Health);
        var sentinel = new ObservationFixture(false);
        sentinel.Sentinel.Status = new() { CurrentPrimary = "cache-vks-data-0" };
        sentinel.Nodes.Clear();
        Assert.Equal(TopologyHealthVerdict.Unknown, (await sentinel.ObserveSentinel()).Health);
    }

    [Fact]
    public async Task ThreeZonesCoverAllSlotsWithNoDrift()
    {
        var f = new ObservationFixture();
        var topology = await f.ObserveCluster();
        Assert.True(topology.Health == TopologyHealthVerdict.Healthy, string.Join(", ", topology.Reasons));
        Assert.Equal(16384, topology.AssignedSlotCount);
        Assert.Empty(topology.UnassignedSlotRanges);
        Assert.Empty(topology.ConflictingSlots);
        Assert.Equal(5, Assert.IsType<Observation<long>.Known>(topology.MaxClusterEpoch).Value);
        Assert.Equal(3, topology.Shards.SelectMany(s => s.Members).Select(m => m.Zone).Distinct().Count());
        foreach (var m in topology.Shards.SelectMany(s => s.Members))
        {
            Assert.False(m.StaticConfigDrifted);
            Assert.False(Runtime(m).AclDrifted);
            Assert.Empty(Runtime(m).DynamicConfigDrift);
            Assert.Equal(TlsRotationStatus.Converged, Runtime(m).TlsRotationStatus);
        }
    }

    [Fact]
    public async Task ColdRestoreGapAndConflictingClaimsAreDistinct()
    {
        var f = new ObservationFixture();
        var last = f.Nodes[Ip(4)];
        f.Nodes[Ip(4)] = last with { Cluster = last.Cluster! with { Nodes = [] } };
        var gap = await f.ObserveCluster();
        Assert.Equal(10923, gap.AssignedSlotCount);
        Assert.Equal(new SlotRange(10923, 16383), Assert.Single(gap.UnassignedSlotRanges));
        Assert.Equal(TopologyHealthVerdict.Degraded, gap.Health);
        f.Nodes[Ip(4)] = last with { Cluster = last.Cluster! with { Nodes = [Claim(4, new(10922, 16383))] } };
        var conflict = await f.ObserveCluster();
        Assert.Equal(10922, Assert.Single(conflict.ConflictingSlots));
        Assert.Empty(conflict.UnassignedSlotRanges);
        Assert.Equal(TopologyHealthVerdict.Unknown, conflict.Health);
    }

    [Fact]
    public async Task ReplicaUnavailableOrLaggingDegradesOnlyItsShard()
    {
        var f = new ObservationFixture();
        f.Nodes.Remove(Ip(1));
        f.Nodes[Ip(2)] = f.Nodes[Ip(2)] with { Role = new RoleInfo.Primary(2000100, []) };
        var topology = await f.ObserveCluster();
        Assert.Equal(TopologyHealthVerdict.Degraded, topology.Health);
        Assert.IsType<Observation<ObservedNodeRuntime>.Unreachable>(topology.Shards[0].Members[1].Runtime);
        var replica = Runtime(topology.Shards[1].Members[1]);
        Assert.Equal(2000000, Assert.IsType<Observation<long>.Known>(replica.ReplicationLagBytes).Value);
        Assert.IsType<Observation<long>.Unknown>(replica.LastPrimaryAckSeconds);
    }

    [Theory]
    [InlineData(78, GuardBlockReason.VolumeIncarnationMismatch)]
    [InlineData(79, GuardBlockReason.NativeIdentityMismatch)]
    public async Task GuardBlocksRecoveryEvenDuringBackoff(int code, GuardBlockReason expected)
    {
        var f = new ObservationFixture();
        var terminated = new V1ContainerState { Terminated = new() { ExitCode = code } };
        f.Objects.OfType<V1Pod>().First().Status.ContainerStatuses = [new()
        {
            Name = "valkey", State = code == 78 ? terminated : new() { Waiting = new() { Reason = "CrashLoopBackOff" } },
            LastState = terminated
        }];
        var topology = await f.ObserveCluster();
        Assert.Equal(TopologyHealthVerdict.RecoveryRequired, topology.Health);
        Assert.Equal(expected, topology.Shards[0].Members[0].GuardFailure);
    }

    [Fact]
    public async Task LostVolumesAreDifferentFromLostConnectivity()
    {
        var f = new ObservationFixture();
        f.Cluster.Status = new() { CurrentShards = 3 };
        foreach (var claim in f.Objects.OfType<V1PersistentVolumeClaim>().Take(2)) claim.Status.Phase = "Lost";
        f.Nodes.Remove(Ip(0));
        f.Nodes.Remove(Ip(1));
        Assert.Equal(TopologyHealthVerdict.RecoveryRequired, (await f.ObserveCluster()).Health);
    }

    [Fact]
    public async Task UsernameElectionPrecedesPasswordResolution()
    {
        var f = new ObservationFixture();
        var at = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        ValkeyUser User(string name, DateTime? created, string secret = "pwd") => new()
        {
            Metadata = new() { Name = name, NamespaceProperty = "ns", CreationTimestamp = created },
            Spec = new()
            {
                TargetRef = new() { Name = "cache" },
                Username = "alice",
                PasswordSecretRef = new() { Name = secret },
                AclRules = ["+get"]
            }
        };
        var winner = User("c", at, "missing");
        winner.Status = new() { TargetUid = " " };
        var stale = User("stale", at.AddDays(-1));
        stale.Status = new() { TargetUid = "old" };
        var invalid = User("invalid", at.AddDays(-1));
        invalid.Spec!.AclRules = ["+@all"];
        f.Objects.AddRange([User("a", null), User("b", at.AddDays(1)), User("d", at), winner, stale, invalid,
            new V1Secret { Metadata = new() { Name = "pwd", NamespaceProperty = "ns" },
                Data = new Dictionary<string, byte[]> { ["password"] = "valid"u8.ToArray() } }]);

        var selection = await AclUserSelection.ReadAsync(f.Reader(), f.Target, default);
        Assert.Equal("c", selection.Winners["alice"].Metadata.Name);
        Assert.Empty(selection.Applications);
        var topology = await f.ObserveCluster();
        Assert.Equal(6, topology.Artifacts.Users.Count);
        Assert.All(topology.Artifacts.Users, u => Assert.False(u.PasswordAvailable));
        Assert.Equal(TopologyHealthVerdict.Healthy, topology.Health);
        Assert.All(topology.Shards.SelectMany(s => s.Members), m => Assert.False(Runtime(m).AclDrifted));
    }

    [Fact]
    public async Task RemovedKeysStaticDriftApplicationUsersAndTlsAreVisible()
    {
        var f = new ObservationFixture();
        f.Cluster.Spec!.Config = new() { ["timeout"] = "42", ["maxmemory"] = "1mb" };
        var first = f.Nodes[Ip(0)];
        f.Nodes[Ip(0)] = first with
        {
            Config = new Dictionary<string, string> { ["timeout"] = "1", ["maxmemory"] = "1048576", ["hz"] = "20" },
            Tls = first.Tls! with { ServerSerial = "ABCD" }
        };
        f.Objects.OfType<V1Pod>().First().Metadata.Annotations.Clear();
        f.Objects.Add(new ValkeyUser
        {
            Metadata = new() { Name = "alice", NamespaceProperty = "ns" },
            Spec = new() { TargetRef = new() { Name = "cache" }, Username = "alice", PasswordSecretRef = new() { Name = "pwd" }, AclRules = ["+get"] }
        });
        f.Objects.Add(new V1Secret
        {
            Metadata = new() { Name = "pwd", NamespaceProperty = "ns" },
            Data = new Dictionary<string, byte[]> { ["password"] = Encoding.UTF8.GetBytes("test-only") }
        });
        var topology = await f.ObserveCluster();
        var m = topology.Shards[0].Members[0];
        var live = Runtime(m);
        Assert.True(m.StaticConfigDrifted);
        Assert.Equal(new ConfigDriftEntry("20", "10"), live.DynamicConfigDrift["hz"]);
        Assert.Equal(new ConfigDriftEntry("1", "42"), live.DynamicConfigDrift["timeout"]);
        Assert.DoesNotContain("maxmemory", live.DynamicConfigDrift.Keys);
        Assert.True(Assert.Single(topology.Artifacts.Users).PasswordAvailable);
        Assert.True(live.AclDrifted);
        Assert.Equal(TlsRotationStatus.PendingReload, live.TlsRotationStatus);
    }

    [Fact]
    public async Task ForeignPodNeverReceivesCredentialsAndRetainedClaimIsPreserved()
    {
        var f = new ObservationFixture();
        var pod = f.Objects.OfType<V1Pod>().First();
        pod.Metadata.Labels[WorkloadLabels.TargetUid] = "other";
        f.Cluster.Status = new() { Members = [new() { Name = pod.Metadata.Name, MemberId = 0, Tier = "Core", ShardId = 0, Incarnation = 1 }] };
        f.Add(new(MemberRole.Reader, 9, 2), Ip(9));
        f.Objects.Remove(f.Objects.OfType<V1Pod>().Last());
        var probed = new System.Collections.Concurrent.ConcurrentBag<string>();
        f.BeforeProbe = (request, _) => { probed.Add(request.Endpoint.Host); return Task.CompletedTask; };
        var topology = await f.ObserveCluster();
        Assert.Equal(ObjectPresence.Conflicting, topology.Shards[0].Members[0].PodPresence);
        Assert.DoesNotContain(Ip(0), probed);
        Assert.Equal("cache-vkc-r9-pvc-2", Assert.Single(topology.RetainedPvcs).PvcName);
        Assert.Equal(TopologyHealthVerdict.Unknown, topology.Health);
    }

    [Fact]
    public async Task QuorumExcludesTiltAndRequiresUniqueMatchingPrimary()
    {
        var f = new ObservationFixture(false);
        var first = f.Nodes[Ip(3)];
        f.Nodes[Ip(3)] = first with { Sentinel = first.Sentinel! with { Tilt = true }, Voter = Vote(Ip(1)) };
        var topology = await f.ObserveSentinel();
        Assert.Equal("cache-vks-data-0", Assert.IsType<Observation<string>.Known>(topology.ConsensusPrimaryMember).Value);
        Assert.Equal(TopologyHealthVerdict.Degraded, topology.Health);
        f.Nodes[Ip(4)] = f.Nodes[Ip(4)] with { Voter = Vote(Ip(1)) };
        Assert.IsType<Observation<string>.Unknown>((await f.ObserveSentinel()).ConsensusPrimaryMember);
        f.Nodes.Remove(Ip(4));
        Assert.IsType<Observation<string>.Unknown>((await f.ObserveSentinel()).ConsensusPrimaryMember);
        f.Nodes[Ip(3)] = first;
        f.Nodes[Ip(1)] = f.Nodes[Ip(1)] with { Role = new RoleInfo.Primary(100, []) };
        Assert.IsType<Observation<string>.Unknown>((await f.ObserveSentinel()).ConsensusPrimaryMember);
    }

    [Fact]
    public async Task SentinelDriftAndHandshakeMismatch()
    {
        var f = new ObservationFixture(false);
        f.Sentinel.Spec!.DownAfterMilliseconds++;
        f.Nodes[Ip(3)] = f.Nodes[Ip(3)] with { PeerIdentity = f.Identity with { Sha256Fingerprint = "different" } };
        var topology = await f.ObserveSentinel();
        var voter = Runtime(topology.Voters[0]);
        Assert.Equal(new ConfigDriftEntry("5000", "5001"), voter.DynamicConfigDrift["down-after-milliseconds"]);
        Assert.Equal(TlsRotationStatus.PendingReload, voter.TlsRotationStatus);
        Assert.Equal(TlsRotationStatus.Converged, Runtime(topology.Voters[1]).TlsRotationStatus);
    }

    [Fact]
    public async Task BoundedConcurrentProbesTimeoutAndCallerCancellation()
    {
        var f = new ObservationFixture();
        int active = 0;
        List<int> counts = [];
        f.BeforeProbe = async (request, token) =>
        {
            lock (counts) counts.Add(++active);
            try { await Task.Delay(request.Endpoint.Host == Ip(1) ? Timeout.Infinite : 5, token); }
            finally { lock (counts) active--; }
        };
        var result = await f.ObserveCluster(new() { MaxConcurrentProbes = 2, ProbeTimeout = TimeSpan.FromMilliseconds(200) });
        Assert.Equal(2, counts.Max());
        Assert.Equal(6, counts.Count);
        Assert.IsType<Observation<ObservedNodeRuntime>.Unreachable>(result.Shards[0].Members[1].Runtime);
        Assert.Equal(TopologyHealthVerdict.Degraded, result.Health);
        using var cts = new CancellationTokenSource();
        f.BeforeProbe = (_, token) => { cts.Cancel(); token.ThrowIfCancellationRequested(); return Task.CompletedTask; };
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => f.ObserveCluster(ct: cts.Token));
    }

    [Fact]
    public async Task OnlyDurablePrimaryLossBlocksNativeElection()
    {
        var f = new ObservationFixture();
        f.Cluster.Status = new()
        {
            CurrentShards = 3,
            Members = [.. new[] { 0, 2, 4 }.Select(i => new ValkeyMemberRecord
            {
                Name = $"cache-vkc-s{i / 2}-{i}", Tier = "Core", ShardId = i / 2, ObservedRole = "Primary", NativeId = $"id{i}"
            })]
        };
        f.Nodes.Remove(Ip(0));
        f.Nodes.Remove(Ip(2));
        var outage = await f.ObserveCluster();
        Assert.Equal(TopologyHealthVerdict.Unknown, outage.Health);
        Assert.IsType<Observation<string>.Unknown>(outage.Shards[0].PrimaryMember);
        foreach (var pvc in f.Objects.OfType<V1PersistentVolumeClaim>().Where(p =>
            p.Metadata.Name is "cache-vkc-s0-0-pvc-1" or "cache-vkc-s1-2-pvc-1")) pvc.Status.Phase = "Lost";
        var lost = await f.ObserveCluster();
        Assert.Equal(TopologyHealthVerdict.RecoveryRequired, lost.Health);
        Assert.Contains("Permanent loss of primary voting quorum", lost.Reasons);
    }

    [Fact]
    public async Task SnapshotDetachesMigrationEvidenceAndSeparatesExtraMembers()
    {
        var f = new ObservationFixture();
        f.Add(new(MemberRole.Reader, 8, 1, 0), Ip(8));
        f.Add(new(MemberRole.Reader, 9, 1, 0), Ip(9));
        f.Cluster.Spec!.ReadersPerShard = 1;
        var fields = new Dictionary<string, string> { ["state"] = "running" };
        SlotRange[] slots = [new(4, 7)];
        var task = new SlotMigration("task", "import", slots, "id0", "id2", "running", null, fields);
        var primary = f.Nodes[Ip(0)];
        f.Nodes[Ip(0)] = primary with { Cluster = primary.Cluster! with { Migrations = [task, task with { State = "completed" }] } };
        var topology = await f.ObserveCluster();
        Assert.Equal(TopologyHealthVerdict.Degraded, topology.Health);
        Assert.Equal(8, Assert.Single(topology.Readers).MemberId);
        Assert.Equal(9, Assert.Single(topology.Orphans).MemberId);
        fields.Clear();
        slots[0] = new(11, 12);
        var saved = Assert.Single(topology.Migrations);
        Assert.Equal("running", saved.Fields["state"]);
        Assert.Equal(new SlotRange(4, 7), Assert.Single(saved.SlotRanges));
    }

    [Fact]
    public async Task InconsistentShardAndNodeClaimsAreUnknown()
    {
        var f = new ObservationFixture();
        var primary = f.Nodes[Ip(0)];
        var leader = new ShardNode("id0", "master", Ip(0), 6379, null, "online", 100, null, null);
        f.Nodes[Ip(0)] = primary with { Cluster = primary.Cluster! with { Shards = [new("s0", [new(0, 5461)], [leader])] } };
        Assert.Equal(TopologyHealthVerdict.Unknown, (await f.ObserveCluster()).Health);
    }

    [Fact]
    public async Task MissingTlsMaterialAndUnscheduledPodsStayExplicitlyUnknown()
    {
        var f = new ObservationFixture();
        f.Objects.Remove(f.Tls);
        f.Objects.OfType<V1Pod>().First().Spec.NodeName = null;
        var result = await f.ObserveCluster();
        Assert.IsType<Observation<CertificateIdentity>.Unknown>(result.Artifacts.DesiredCertificate);
        var first = result.Shards[0].Members[0];
        Assert.Equal("Pod not yet scheduled", Assert.IsType<Observation<string>.Unknown>(first.Zone).Reason);
        Assert.IsType<Observation<ObservedNodeRuntime>.Unknown>(first.Runtime);
        Assert.Equal(TopologyHealthVerdict.Unknown, result.Health);
    }

    [Fact]
    public async Task RotationAndPrimaryAckArePerMemberEvidence()
    {
        var f = new ObservationFixture();
        f.Acl.Data[InternalUsers.Operator + "-secondary"] = "old"u8.ToArray();
        var node = f.Nodes[Ip(0)];
        f.Nodes[Ip(0)] = node with
        {
            Credential = OperatorCredentialUsed.Secondary,
            Replication = new("master", "repl", 100, null, null, 1, null, null, null, null,
                [new(new(Ip(1), 6379), "online", 100, 7)])
        };
        var result = await f.ObserveCluster();
        Assert.Equal(OperatorCredentialUsed.Secondary, Runtime(result.Shards[0].Members[0]).OperatorCredentialUsed);
        var replica = Runtime(result.Shards[0].Members[1]);
        Assert.Equal(OperatorCredentialUsed.Primary, replica.OperatorCredentialUsed);
        Assert.Equal(7, Assert.IsType<Observation<long>.Known>(replica.LastPrimaryAckSeconds).Value);
        Assert.Equal(TopologyHealthVerdict.Degraded, result.Health);
    }

    [Fact]
    public async Task NewCoreAwaitingReplicationPreservesOwnerButASecondClaimIsUnknown()
    {
        var f = new ObservationFixture();
        var joining = f.Nodes[Ip(1)] with { Role = new RoleInfo.Primary(0, []) };
        f.Nodes[Ip(1)] = joining;
        var result = await f.ObserveCluster();
        var shard = result.Shards[0];
        Assert.Equal(TopologyHealthVerdict.Degraded, result.Health);
        Assert.Equal("cache-vkc-s0-0", Assert.IsType<Observation<string>.Known>(shard.PrimaryMember).Value);
        Assert.Equal(new SlotRange(0, 5460), Assert.Single(shard.Slots));
        Assert.Empty(result.Orphans);

        f.Nodes[Ip(1)] = joining with { Cluster = joining.Cluster! with { Nodes = [Claim(1, new(1, 4))] } };
        var split = await f.ObserveCluster();
        Assert.IsType<Observation<string>.Unknown>(split.Shards[0].PrimaryMember);
        Assert.Equal(TopologyHealthVerdict.Unknown, split.Health);

        f.Nodes[Ip(1)] = joining;
        f.Add(new(MemberRole.Replica, 8, 1, 0), Ip(8));
        var surplus = await f.ObserveCluster();
        Assert.Equal(1, Assert.Single(surplus.Orphans).MemberId);
        Assert.Equal([0, 8], surplus.Shards[0].Members.Select(m => m.MemberId));
    }

    [Fact]
    public async Task RetiringReaderGossipCannotOverrideNewerSlotOwnershipOrHideAConflict()
    {
        var f = new ObservationFixture();
        f.Add(new(MemberRole.Reader, 8, 1, 0), Ip(8));
        var reader = f.Nodes[Ip(8)];
        var claim = Claim(2, new(1, 4));
        f.Nodes[Ip(8)] = reader with { Cluster = reader.Cluster! with { Nodes = [claim with { Epoch = claim.Epoch - 1 }] } };
        var stale = await f.ObserveCluster();
        Assert.Equal(MemberTier.Reader, Assert.Single(stale.Orphans).Tier);
        Assert.Equal(TopologyHealthVerdict.Degraded, stale.Health);
        Assert.Equal(16384, stale.AssignedSlotCount);
        Assert.Empty(stale.ConflictingSlots);

        f.Nodes[Ip(8)] = reader with { Cluster = reader.Cluster! with { Nodes = [claim] } };
        var conflict = await f.ObserveCluster();
        Assert.Equal(TopologyHealthVerdict.Unknown, conflict.Health);
        Assert.Equal([1, 2, 3, 4], conflict.ConflictingSlots);
    }

    [Fact]
    public async Task JoiningAndRetiringReadersDoNotInvalidateSentinelConsensusButSurplusCorePrimaryDoes()
    {
        var f = new ObservationFixture(false);
        f.Sentinel.Spec!.ReadReplicas = 1;
        f.Add(new(MemberRole.Reader, 6, 1), Ip(6));
        f.Nodes[Ip(6)] = f.Nodes[Ip(6)] with { Role = new RoleInfo.Primary(0, []) };
        var result = await f.ObserveSentinel();
        Assert.Equal("cache-vks-data-0", Assert.IsType<Observation<string>.Known>(result.ConsensusPrimaryMember).Value);
        Assert.Equal(TopologyHealthVerdict.Degraded, result.Health);
        Assert.Equal(ObservedNodeRole.Primary, Runtime(Assert.Single(result.Readers)).Role);
        f.Sentinel.Spec.ReadReplicas = 0;
        var retiring = await f.ObserveSentinel();
        Assert.Equal(result.ConsensusPrimaryMember, retiring.ConsensusPrimaryMember);
        Assert.Equal(MemberTier.Reader, Assert.Single(retiring.Orphans).Tier);
        f.Add(new(MemberRole.Primary, 7, 1), Ip(7));
        f.Sentinel.Spec.DataReplicas = 0;
        Assert.IsType<Observation<string>.Unknown>((await f.ObserveSentinel()).ConsensusPrimaryMember);
    }

    [Fact]
    public async Task TemplateDiffIncludesImagesResourcesPortsAndTlsMounts()
    {
        var f = new ObservationFixture();
        async Task<ObservedMember> First() => (await f.ObserveCluster()).Shards[0].Members[0];
        var original = await First();
        Assert.False(original.PodTemplateDrifted);
        Assert.Null(original.ExporterImage);
        var spec = f.Cluster.Spec!;
        Assert.Equal(spec.Pod.Image, original.PodImage);
        spec.Pod.Image = "valkey/valkey:next";
        var changed = await First();
        Assert.True(changed.ImageDrifted);
        Assert.True(changed.PodTemplateDrifted);
        spec.Pod.Image = original.PodImage!;
        spec.Metrics.Enabled = true;
        Assert.True((await First()).ImageDrifted);
        spec.Metrics.Enabled = false;
        spec.Pod.Resources = new() { Requests = new() { ["cpu"] = "100m" } };
        changed = await First();
        Assert.False(changed.ImageDrifted);
        Assert.True(changed.PodTemplateDrifted);
        spec.Pod.Resources = new() { Limits = new() { ["memory"] = "128Mi" } };
        Assert.True((await First()).PodTemplateDrifted);
        spec.Pod.Resources = null;
        var container = f.Objects.OfType<V1Pod>().First().Spec.Containers.Single();
        container.Ports[0].ContainerPort++;
        Assert.True((await First()).PodTemplateDrifted);
        container.Ports[0].ContainerPort--;
        container.VolumeMounts.Remove(container.VolumeMounts.Single(m => m.Name == "tls"));
        Assert.True((await First()).PodTemplateDrifted);
    }

    [Fact]
    public async Task ExistingExporterImageIsObservable()
    {
        var f = new ObservationFixture(false, populate: false);
        f.Target.Metrics.Enabled = true;
        f.Add(new(MemberRole.Sentinel, 1, 1), Ip(1));
        var original = Assert.Single((await f.ObserveSentinel()).Voters);
        Assert.Equal(f.Target.Metrics.Image, original.ExporterImage);
        Assert.False(original.PodTemplateDrifted);
        f.Target.Metrics.Image = "exporter:next";
        Assert.True(Assert.Single((await f.ObserveSentinel()).Voters).ImageDrifted);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RetainedPvcDoesNotAffectHealthyTopology(bool cluster)
    {
        var f = new ObservationFixture(cluster);
        f.Add(new(MemberRole.Reader, 8, 1), Ip(8));
        f.Objects.Remove(f.Objects.OfType<V1Pod>().Last());
        f.Objects.OfType<V1PersistentVolumeClaim>().Last().Status.Phase = "Pending";
        if (cluster)
        {
            f.Cluster.Status = new()
            {
                Members = [new() { Name = "cache-vkc-r8", Tier = "Reader", MemberId = 8, Incarnation = 1 }]
            };
            var result = await f.ObserveCluster();
            Assert.Empty(result.Orphans);
            Assert.False(Assert.Single(result.RetainedPvcs).PvcBound);
            Assert.Equal(TopologyHealthVerdict.Healthy, result.Health);
        }
        else
        {
            var result = await f.ObserveSentinel();
            Assert.Empty(result.Orphans);
            Assert.False(Assert.Single(result.RetainedPvcs).PvcBound);
            Assert.True(result.Health == TopologyHealthVerdict.Healthy, string.Join(", ", result.Reasons));
        }
    }

    [Fact]
    public async Task WrongMountConflictsWithoutRecordOrExpectedClaim()
    {
        var f = new ObservationFixture();
        f.Objects.Remove(f.Objects.OfType<V1PersistentVolumeClaim>().First());
        var pod = f.Objects.OfType<V1Pod>().First();
        pod.Spec.Volumes.Single(v => v.Name == "data").PersistentVolumeClaim.ClaimName = "other";
        var result = await f.ObserveCluster();
        var member = result.Shards[0].Members.Single(m => m.MemberId == 0);
        Assert.Equal(ObjectPresence.Conflicting, member.PodPresence);
        Assert.Equal(ObjectPresence.Missing, member.PvcPresence);
        Assert.IsType<Observation<ObservedNodeRuntime>.Unknown>(member.Runtime);
        Assert.Equal(TopologyHealthVerdict.Unknown, result.Health);
    }

    [Fact]
    public async Task GossipIsPerNodeAndStalePeersExcludeDesiredIdentities()
    {
        var f = new ObservationFixture();
        var owner = new string('a', 40);
        var replica = new string('b', 40);
        var ghost = new string('c', 40);
        var removed = new string('d', 40);
        var node = f.Nodes[Ip(0)];
        var entries = new List<ClusterNode>
        {
            Claim(0, new(0, 5460)) with { Id = owner },
            new(replica, Ip(1), ["slave"], owner, 4, "connected", [], []),
            new(ghost, ":0", ["fail", "noaddr"], null, 1, "disconnected", [], []),
            new(removed, Ip(8), ["master"], null, 1, "connected", [], []),
            new("invalid", ":0", ["handshake"], null, 1, "disconnected", [], [])
        };
        f.Nodes[Ip(0)] = node with { NativeId = owner, Cluster = node.Cluster! with { Nodes = entries } };
        f.Nodes[Ip(1)] = f.Nodes[Ip(1)] with { NativeId = replica };
        var result = await f.ObserveCluster();
        entries.Clear();
        var primary = Runtime(result.Shards[0].Members[0]);
        Assert.Equal("ok", primary.ClusterState);
        Assert.True(primary.KnownClusterNodeIds.SetEquals([owner, replica, ghost, removed]));
        Assert.Empty(Runtime(result.Shards[0].Members[1]).KnownClusterNodeIds);
        Assert.True(result.StaleClusterNodeIds.SetEquals([ghost, removed]));
    }

    [Fact]
    public async Task PersistenceTlsAndConfigUseCanonicalRuntimeValues()
    {
        var f = new ObservationFixture();
        var spec = f.Cluster.Spec!;
        spec.Config = new() { ["notify-keyspace-events"] = "Ex", ["maxmemory"] = "123bad" };
        spec.Persistence.AppendFsync = "always";
        spec.Persistence.SaveSchedules = ["60  1", "30 20"];
        spec.Tls.AutoReloadIntervalSeconds = 90;
        var node = f.Nodes[Ip(0)];
        var config = new Dictionary<string, string>(node.Config)
        {
            ["notify-keyspace-events"] = "xE",
            ["maxmemory"] = "123",
            ["save"] = "\"\""
        };
        f.Nodes[Ip(0)] = node with { Config = config };
        var member = (await f.ObserveCluster()).Shards[0].Members[0];
        Assert.False(member.PodTemplateDrifted);
        var drift = Runtime(member).DynamicConfigDrift;
        Assert.Equal(4, drift.Count);
        Assert.Equal("123bad", drift["maxmemory"].Desired);
        Assert.Equal("60 1 30 20", drift["save"].Desired);
        Assert.Equal("always", drift["appendfsync"].Desired);
        Assert.Equal("90", drift["tls-auto-reload-interval"].Desired);
        spec.Persistence.SaveSchedules = [];
        spec.Persistence.AppendFsync = "everysec";
        spec.Tls.AutoReloadIntervalSeconds = 60;
        spec.Config["maxmemory"] = "123b";
        spec.Config["notify-keyspace-events"] = "AKE";
        config["notify-keyspace-events"] = "g$lshzxeEK";
        spec.Config["slowlog-max-len"] = "45";
        config["slowlog-max-len"] = config["commandlog-slow-execution-max-len"] = "45";
        Assert.Empty(Runtime((await f.ObserveCluster()).Shards[0].Members[0]).DynamicConfigDrift);
    }

    [Fact]
    public async Task InternalUserFlagsAndSelectorsAreEnforced()
    {
        var f = new ObservationFixture();
        var node = f.Nodes[Ip(0)];
        var users = new Dictionary<string, AclUserInfo?>(node.Users);
        f.Nodes[Ip(0)] = node with { Users = users };
        var user = users[InternalUsers.Operator]!;
        foreach (var mutation in new[]
        {
            user with { Flags = ["on", "nosanitize-payload"] },
            user with { Flags = ["on", "nopass"] },
            user with { Selectors = [new Dictionary<string, string>()] },
            user with { Commands = "-@all" },
            user with { Keys = "" },
            user with { Channels = "" }
        })
        {
            users[InternalUsers.Operator] = mutation;
            Assert.True(Runtime((await f.ObserveCluster()).Shards[0].Members[0]).AclDrifted);
        }
    }

    [Theory]
    [InlineData(null)]
    [InlineData("Pending")]
    [InlineData("Bootstrapping")]
    public async Task PartialReadinessWithoutAllocatedSlotsIsStillBootstrap(string? phase)
    {
        var f = new ObservationFixture();
        f.Cluster.Status = new()
        {
            Phase = phase,
            Members = [new() { Name = "cache-vkc-s0-0", Tier = "Core", ShardId = 0, NativeId = "id0", ObservedRole = "Primary" }]
        };
        var first = f.Nodes[Ip(0)];
        f.Nodes.Clear();
        f.Nodes[Ip(0)] = first with
        {
            Cluster = first.Cluster! with { Nodes = [], Info = first.Cluster.Info with { SlotsAssigned = 0, State = "fail" } }
        };
        Assert.Equal(TopologyHealthVerdict.Unbootstrapped, (await f.ObserveCluster()).Health);
        f.Cluster.Status.Phase = "Ready";
        Assert.Equal(TopologyHealthVerdict.Unknown, (await f.ObserveCluster()).Health);
    }

    [Fact]
    public async Task RestoredClusterCanActivateAdditionalEmptyShards()
    {
        var f = new ObservationFixture();
        f.Cluster.Spec!.Shards = 5;
        f.Cluster.Status = new() { Phase = "Ready", CurrentShards = 5, CompletedRestoreUid = "done" };
        foreach (var id in new[] { 6, 8 })
        {
            f.Add(new(MemberRole.Primary, id, 1, id / 2), Ip(id));
            f.Add(new(MemberRole.Replica, id + 1, 1, id / 2), Ip(id + 1));
            var primary = f.Nodes[Ip(id)];
            f.Nodes[Ip(id)] = primary with { Cluster = primary.Cluster! with { Nodes = [] } };
        }
        var result = await f.ObserveCluster();
        Assert.Equal(TopologyHealthVerdict.Degraded, result.Health);
        Assert.Equal(16384, result.AssignedSlotCount);
        Assert.All(result.Shards.Skip(3), s => Assert.IsType<Observation<string>.Known>(s.PrimaryMember));
    }

    [Fact]
    public async Task SlotOwningMonotonicShardWinsOverEmptyLowerId()
    {
        var f = new ObservationFixture();
        f.Cluster.Spec!.Shards = 4;
        f.Cluster.Status = new() { Phase = "Ready", CurrentShards = 4, NextShardId = 8 };
        f.Add(new(MemberRole.Primary, 6, 1, 7), Ip(6));
        f.Add(new(MemberRole.Replica, 7, 1, 7), Ip(7));
        void Set(int id, params ClusterNode[] nodes)
        {
            var node = f.Nodes[Ip(id)];
            f.Nodes[Ip(id)] = node with { Cluster = node.Cluster! with { Nodes = nodes } };
        }
        Set(4, Claim(4, new(10923, 14999)));
        Set(6, Claim(6, new(15000, 16383)));
        var result = await f.ObserveCluster();
        Assert.Equal(TopologyHealthVerdict.Healthy, result.Health);
        Assert.Equal([0, 1, 2, 7], result.Shards.Select(s => s.ShardId));
        Assert.Empty(result.Orphans);
        f.Add(new(MemberRole.Primary, 8, 1, 3), Ip(8));
        Set(8);
        var surplus = await f.ObserveCluster();
        Assert.Equal([0, 1, 2, 7], surplus.Shards.Select(s => s.ShardId));
        Assert.Equal(3, Assert.Single(surplus.Orphans).ShardId);
    }

    [Fact]
    public async Task BootstrapNeverMasksConflictingVotesOrLostEstablishedQuorum()
    {
        var f = new ObservationFixture(false);
        f.Sentinel.Spec!.Quorum = 3;
        f.Sentinel.Status = new() { Phase = "Bootstrapping" };
        f.Nodes.Remove(Ip(5));
        var second = f.Nodes[Ip(4)];
        f.Nodes[Ip(4)] = second with { Voter = Vote(Ip(1)) };
        Assert.Equal(TopologyHealthVerdict.Unknown, (await f.ObserveSentinel()).Health);
        f.Nodes[Ip(4)] = second with { NativeId = f.Nodes[Ip(3)].NativeId };
        Assert.Equal(TopologyHealthVerdict.Unknown, (await f.ObserveSentinel()).Health);
        f.Nodes[Ip(4)] = second;
        Assert.Equal(TopologyHealthVerdict.Unbootstrapped, (await f.ObserveSentinel()).Health);
        f.Sentinel.Status.ReadySentinels = 1;
        Assert.Equal(TopologyHealthVerdict.Unknown, (await f.ObserveSentinel()).Health);
    }

    [Fact]
    public async Task OnlyZeroOffsetUnrecordedCorePrimariesCanJoin()
    {
        var f = new ObservationFixture(false);
        var joining = f.Nodes[Ip(2)] with { Role = new RoleInfo.Primary(0, []) };
        f.Nodes[Ip(2)] = joining;
        var record = new ValkeyMemberRecord { Name = "cache-vks-data-2", Tier = "Core", ObservedRole = "Replica" };
        f.Sentinel.Status = new() { Phase = "Ready", CurrentPrimary = "cache-vks-data-0", Members = [record] };
        var view = await f.ObserveSentinel();
        Assert.Equal(TopologyHealthVerdict.Degraded, view.Health);
        Assert.Equal("cache-vks-data-0", Assert.IsType<Observation<string>.Known>(view.ConsensusPrimaryMember).Value);
        record.ObservedRole = "Primary";
        Assert.Equal(TopologyHealthVerdict.Unknown, (await f.ObserveSentinel()).Health);
        record.ObservedRole = "Replica";
        f.Sentinel.Status.CurrentPrimary = record.Name;
        Assert.Equal(TopologyHealthVerdict.Unknown, (await f.ObserveSentinel()).Health);
        f.Sentinel.Status.CurrentPrimary = "cache-vks-data-0";
        f.Nodes[Ip(2)] = joining with { Role = new RoleInfo.Primary(1, []) };
        Assert.Equal(TopologyHealthVerdict.Unknown, (await f.ObserveSentinel()).Health);
    }
}
