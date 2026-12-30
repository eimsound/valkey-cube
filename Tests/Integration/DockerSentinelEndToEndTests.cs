using System.Security.Cryptography;
using k8s.Models;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Integration.DockerRuntime;

namespace ValkeyCube.Tests.Integration;

[Collection("Integration")]
public sealed class DockerSentinelEndToEndTests
{
    [DockerFact]
    public async Task MutualTlsReaderAndCoordinatedFailover()
    {
        using var certs = new TestCertificates();
        await using var f = new DockerRuntime(false);
        await f.Client.CreateAsync(certs.Secret());
        var db = await f.Sentinel();
        db.Spec!.Tls = new() { Enabled = true, RequireClientAuth = true, SecretName = "tls" };
        // Keep the winner in place beyond the rollout instead of scheduling a return to member zero.
        db.Spec.Placement.Failback.Enabled = false;
        await f.Client.UpdateAsync(db);
        await f.Until(async () => (await f.Pods()).Length == 3);
        Assert.All(await f.Pods(), p => Assert.Equal("sentinel-data", p.Spec.Containers[0].Args[0]));
        await f.Until(async () => (await f.Sentinel()).Status?.Phase == "Ready");
        db = await f.Sentinel();
        Assert.Equal(3, db.Status!.ReadyDataNodes);
        Assert.Equal(3, db.Status.ReadySentinels);
        var original = Assert.IsType<string>(db.Status.CurrentPrimary);
        var observer = new SentinelObserver(f.Client, f.Probe);
        var snapshot = await observer.ObserveAsync(db);
        Assert.Equal(original, Assert.IsType<Observation<string>.Known>(snapshot.ConsensusPrimaryMember).Value);
        Assert.All(snapshot.Voters.Concat(snapshot.Core), member =>
        {
            var live = member.Live!;
            Assert.Equal(new Version(9, 2, 2), live.Version);
            Assert.Equal(TlsRotationStatus.Converged, live.TlsRotationStatus);
            Assert.Equal(certs.Leaf.SerialNumber, live.RemoteCertificate!.SerialNumber);
            Assert.Equal(certs.Leaf.GetCertHashString(HashAlgorithmName.SHA256), live.RemoteCertificate.Sha256Fingerprint);
        });
        Assert.All(snapshot.Voters, voter => Assert.True(voter.Live!.Vote!.QuorumAvailable));
        var bootstrap = (await f.Read<V1Secret>("db-vks-acl")).Data[PodBuilder.Bootstrap];
        Assert.Contains($"sentinel monitor mymaster {(await f.Read<V1Pod>(original)).Status.PodIP} 6379 2",
            System.Text.Encoding.UTF8.GetString(bootstrap));
        string password = (await f.Credentials()).OperatorPrimaryPassword;
        Task<ValkeyClient> Login(V1Pod pod) => Connect(pod, password, tls: new(
            pod.Metadata.Name + ".db-vks-peers.ns.svc.cluster.local", certs.Root, certs.Leaf));
        using (var primary = await Login(await f.Read<V1Pod>(original)))
            Assert.Equal(new Resp3Value.SimpleString("OK"), await primary.ExecuteAsync(["SET", "message", "survives"]));

        db.Spec!.ReadReplicas = 1;
        await f.Client.UpdateAsync(db);
        await f.Until(async () => (await f.Sentinel()).Status is { Phase: "Ready", ReadReplicas: 1, ReadyReadReplicas: 1 });
        Assert.Equal(WorkloadLabels.FormatReaderSelector("ValkeySentinel", "db"), (await f.Sentinel()).Status!.ReaderSelector);
        var reader = Assert.Single(await f.Pods(), p => p.Metadata.Labels[WorkloadLabels.Tier] == "reader");
        using (var replica = await Login(reader))
        {
            Assert.Equal("0", (await replica.ConfigGetAsync("replica-priority"))["replica-priority"]);
            Assert.IsType<RoleInfo.Replica>(await replica.RoleAsync());
            Assert.Equal("survives", await Get(replica, "message"));
        }

        // Model the last stale Pod in a rollout. All eligible replicas already match the template.
        var stale = await f.Read<V1Pod>(original);
        stale.Metadata.Annotations[WorkloadLabels.StaticConfigHash] = "previous";
        await f.Client.UpdateAsync(stale);
        bool dispatched = false;
        await f.Until(async () =>
        {
            var status = (await f.Sentinel()).Status!;
            Assert.NotEqual(reader.Metadata.Name, status.CurrentPrimary);
            dispatched |= f.State.TryGetDispatchedStep(db.Metadata.Uid, status.Operation)
                is ControlledSentinelFailoverStep { PrimaryName: "mymaster" };
            return status.Phase == "Ready" && status.CurrentPrimary != original && status.ReadyReadReplicas == 1;
        });
        Assert.True(dispatched);
        db = await f.Sentinel();
        snapshot = await observer.ObserveAsync(db);
        var elected = Assert.IsType<Observation<string>.Known>(snapshot.ConsensusPrimaryMember).Value;
        Assert.Equal(db.Status!.CurrentPrimary, elected);
        Assert.Contains(snapshot.Core, m => m.Name == elected);
        foreach (var member in snapshot.Core)
            Assert.Equal(member.Name == elected ? "primary" : "replica", member.CurrentRoleLabel);
        using var successor = await Login(await f.Read<V1Pod>(elected));
        Assert.Equal("survives", await Get(successor, "message"));
    }
}
