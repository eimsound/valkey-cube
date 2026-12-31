using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

[Collection("Topology status")]
public sealed class ColdRestartTests
{
    private const string Key = "valkey-cube.io/cold-restart-cluster";

    private static async Task Stop(TopologyFixture f)
    {
        await f.Bootstrap();
        var root = await f.Cluster();
        var records = root.Status!.Members!;
        var nodes = new List<ValkeyColdNode>();
        foreach (var group in records.GroupBy(m => m.ShardId!.Value))
        {
            var primary = group.Single(m => m.ObservedRole == "Primary");
            foreach (var r in group)
            {
                nodes.Add(new()
                {
                    Pod = r.Name,
                    PvcUid = r.PvcUid!,
                    NativeId = r.NativeId!,
                    ShardId = group.Key,
                    Incarnation = r.Incarnation!.Value,
                    Ip = $"10.0.0.{group.Key * 2 + r.MemberId + 1}",
                    PrimaryId = r == primary ? null : primary.NativeId,
                    NativeShardId = r == primary ? (group.Key + 10).ToString("x40") : null,
                    ConfigEpoch = r == primary ? group.Key + 1 : null,
                    Slots = r == primary ? [group.Key * 16384 / 3, (group.Key + 1) * 16384 / 3 - 1] : null
                });
            }
        }
        root.Status.ColdBaseline = new()
        {
            Generation = root.Metadata.Generation,
            CurrentEpoch = 3,
            Version = "9.2.2",
            Persistence = root.Spec!.Persistence,
            Nodes = nodes
        };
        await f.Client.Status().UpdateAsync(root);
        foreach (var pod in await f.Client.ListAsync<V1Pod>()) await f.Client.DeleteAsync(pod);
    }

    private static string Token(ValkeyCluster root)
    {
        var batch = root.Status!.ColdRestart!;
        return $"{root.Metadata.Uid}/{batch.Fingerprint}/{batch.Challenge}/{batch.ExpiresAt:O}";
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task MissingOrConflictingVolumeCannotBeAuthorized(bool missing)
    {
        using var f = new TopologyFixture();
        await Stop(f);
        var pvc = (await f.Client.ListAsync<V1PersistentVolumeClaim>()).First();
        await f.Client.DeleteAsync(pvc);
        if (!missing)
        {
            pvc.Metadata.Uid = "replacement";
            pvc.Metadata.ResourceVersion = null;
            await f.Client.CreateAsync(pvc);
        }
        await f.Turn();
        var root = await f.Cluster();
        Assert.Contains(root.Status!.Conditions!, c => c.Type == "RecoveryRequired" && c.Reason == "AllCorePodsMissing" &&
            c.Message.Contains("volume") && c.Message.Contains("ADDSLOTS"));
        Assert.Null(root.Status.ColdRestart?.Challenge);
        Assert.Empty(await f.Client.ListAsync<V1Pod>());
    }

    [Fact]
    public async Task ExpiredChallengeCannotStartAndConsumptionPrecedesPodCreation()
    {
        using var f = new TopologyFixture();
        await Stop(f);
        await f.Turn();
        var root = await f.Cluster();
        Assert.True(root.Status?.ColdRestart != null, root.Status?.Conditions?.FirstOrDefault(c => c.Type == "RecoveryRequired")?.Message);
        string old = Token(root);
        Assert.NotNull(root.Status!.ColdRestart!.Challenge);
        f.Clock.Advance(601);
        (root.Metadata.Annotations ??= new Dictionary<string, string>())[Key] = old;
        await f.Client.UpdateAsync(root);
        await f.Turn();
        root = await f.Cluster();
        Assert.NotEqual(old, Token(root));
        Assert.Empty(await f.Client.ListAsync<V1Pod>());
        var id = root.Status!.ColdRestart!.Challenge;
        var token = Token(root);
        root.Metadata.Annotations[Key] = token;
        await f.Client.UpdateAsync(root);
        await f.Turn();
        root = await f.Cluster();
        Assert.Equal("ColdRestart", root.Status!.Operation!.Kind);
        Assert.Equal(id, root.Status.ColdRestart!.ConsumedId);
        Assert.Null(root.Status.ColdRestart.Challenge);
        Assert.Equal("Progressing", root.Status.Phase);
        Assert.Equal(0, root.Status.ReadyShards);
        var conditions = root.Status.Conditions!.ToDictionary(c => c.Type);
        Assert.Equal("False", conditions["Ready"].Status);
        Assert.Equal("False", conditions["ReadServiceAvailable"].Status);
        Assert.Equal("False", conditions["RecoveryRequired"].Status);
        Assert.Equal("True", conditions["Progressing"].Status);
        Assert.Equal("ColdRestartInProgress", conditions["Progressing"].Reason);
        Assert.Contains("isolation", conditions["Progressing"].Message);
        Assert.DoesNotContain(conditions.Values, c => c.Reason == "AllCorePodsMissing" || c.Message.Contains(token));
        Assert.Empty(await f.Client.ListAsync<V1Pod>());
        for (int count = 1; count <= 6; count++)
        {
            await f.Turn();
            var pods = await f.Client.ListAsync<V1Pod>();
            Assert.Equal(count, pods.Count);
            var batch = (await f.Cluster()).Status!.ColdRestart!;
            foreach (var pod in pods)
            {
                Assert.Equal(pod.Metadata.Uid, batch.PodUids![pod.Metadata.Name]);
                Assert.Equal("false", pod.Metadata.Labels[WorkloadLabels.Serving]);
                Assert.Contains(pod.Spec.Containers.SelectMany(c => c.Env ?? []), e => e.Name == "EXPECTED_NATIVE_ID");
            }
        }
    }
}
