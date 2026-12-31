using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Observation;

public sealed class KubernetesInventoryReaderTests
{
    [Theory]
    [InlineData("Running")]
    [InlineData("Succeeded")]
    [InlineData("Failed")]
    public async Task ExistingBackupPodsDoNotChangeSentinelMembership(string phase)
    {
        var f = new ObservationFixture(cluster: false);
        f.Sentinel.Spec!.ReadReplicas = 1;
        f.Add(new(MemberRole.Reader, 6, 1), ObservationFixture.Ip(6));
        var backup = new ValkeyBackup
        {
            Metadata = new() { Name = "daily", NamespaceProperty = "ns", Uid = "backup-uid" },
            Spec = new() { TargetRef = new() { Kind = f.Target.Names.Kind, Name = f.Target.Names.Name } }
        };
        // preview.2 copied all Job labels, including target-uid, onto the Pod.
        f.Objects.Add(new V1Pod
        {
            Metadata = new()
            {
                Name = "capture",
                NamespaceProperty = "ns",
                Labels = WorkloadLabels.ForBackup(f.Target, backup),
                OwnerReferences = [new() { Kind = "Job", ApiVersion = "batch/v1", Name = "daily", Uid = "job", Controller = true }]
            },
            Spec = new() { Containers = [new() { Name = "upload" }] },
            Status = new() { Phase = phase, PodIP = ObservationFixture.Ip(7) }
        });

        var topology = await f.ObserveSentinel();

        Assert.True(topology.Health == TopologyHealthVerdict.Healthy, string.Join(", ", topology.Reasons));
        Assert.Equal(3, topology.Core.Count);
        Assert.Equal(3, topology.Voters.Count);
        Assert.Equal("cache-vks-read-6", Assert.Single(topology.Readers).Name);
        Assert.Empty(topology.Orphans);
    }

    [Fact]
    public async Task IncompleteMemberStillMakesTopologyUnknownEvenAfterTermination()
    {
        var f = new ObservationFixture();
        var pod = f.Objects.OfType<V1Pod>().First();
        pod.Metadata.Labels.Remove(WorkloadLabels.Tier);
        pod.Spec.Volumes.Clear();
        pod.Status.Phase = "Succeeded";

        var topology = await f.ObserveCluster();

        Assert.Equal(TopologyHealthVerdict.Unknown, topology.Health);
        Assert.Contains($"Incomplete member identity for {pod.Metadata.Name}", topology.Reasons);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task BackupLabelsCannotHideConflictingMembers(bool recorded)
    {
        var f = new ObservationFixture();
        var pod = f.Objects.OfType<V1Pod>().First();
        if (recorded)
        {
            // A backup Pod occupies a recorded member's name but has no member labels or mount.
            f.Cluster.Status = new() { Members = [new() { Name = pod.Metadata.Name, MemberId = 0, Tier = "Core", ShardId = 0, Incarnation = 1 }] };
            pod.Metadata.Labels = WorkloadLabels.Selector(f.Target);
            pod.Spec.Volumes.Clear();
        }
        pod.Metadata.Labels[WorkloadLabels.Component] = "backup";
        pod.Metadata.Labels[WorkloadLabels.BackupUid] = "backup-uid";
        pod.Metadata.Labels[WorkloadLabels.Backup] = "daily";
        pod.Metadata.OwnerReferences = [new() { Kind = "Job", ApiVersion = "batch/v1", Name = "daily", Uid = "job", Controller = true }];

        var topology = await f.ObserveCluster();

        Assert.Equal(TopologyHealthVerdict.Unknown, topology.Health);
        var member = Assert.Single(topology.Shards[0].Members, m => m.Name == pod.Metadata.Name);
        Assert.Equal(ObjectPresence.Conflicting, member.PodPresence);
        Assert.Null(member.Live);
    }
}
