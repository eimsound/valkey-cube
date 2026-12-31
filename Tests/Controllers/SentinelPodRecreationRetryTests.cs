using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Meta;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

[Collection("Topology status")]
public sealed class SentinelPodRecreationRetryTests
{
    private static async Task<ValkeyMemberRecord> LoseReplica(PeripheralFixture f)
    {
        var old = (await f.F.Sentinel()).Status!.Members!.First(m => m.ObservedRole == "Replica");
        await f.Client.DeleteAsync(await f.Read<V1Pod>(old.Name));
        return old;
    }

    [Theory]
    [InlineData(403)]
    [InlineData(422)]
    public async Task PodDenialReleasesRevocationAndBacksOffThroughRestarts(int code)
    {
        using var f = new PeripheralFixture(cluster: false);
        await f.F.Bootstrap();
        await ValkeyUserReconcilerTests.BindUsers(f);
        await f.Run(f.User, "alice");
        var old = await LoseReplica(f);
        var error = code == 403 ? KubeApiException.Forbidden("sensitive") : KubeApiException.Invalid("sensitive");
        var client = new PodClient(f.Client, error, denials: 2);
        ValkeySentinelReconciler Restart() => new(client, client.Scheme, apiReader: f.Client, probe: f.F,
            timeProvider: f.Clock, transport: f.F.Wire, eventRecorder: f.F.Events);

        foreach (int attempt in new[] { 1, 2 })
        {
            int delay = 5 * attempt;
            Assert.Equal(TimeSpan.FromSeconds(delay), (await f.Run(Restart(), "db")).RequeueAfter);
            var denied = (await f.F.Sentinel()).Status!;
            var retry = Assert.Single(denied.TopologyRetries!);
            Assert.Equal(denied.Operation!.Id, retry.Id);
            Assert.Equal("ConfigSync", retry.Kind);
            Assert.Equal("Failed", retry.Phase);
            Assert.Equal(attempt, retry.Attempt);
            Assert.Contains("Kubernetes rejected Pod creation", retry.Message);
            Assert.DoesNotContain("sensitive", retry.Message);
            Assert.DoesNotContain(denied.Conditions!, c => c.Message.Contains("sensitive"));

            f.Clock.Advance(1);
            var user = await f.Read<ValkeyUser>("alice");
            user.Spec!.Enabled = !user.Spec.Enabled;
            await f.Client.UpdateAsync(user);
            int before = f.F.Wire.Sent.Count;
            await f.Run(f.User, "alice");
            var sent = f.F.Wire.Sent.Skip(before).ToArray();
            Assert.Equal(2, sent.Count(c => c == "acl"));
            Assert.Equal(attempt == 1 ? 2 : 0, sent.Count(c => c == "kill alice"));
            var partial = (await f.Read<ValkeyUser>("alice")).Status!;
            Assert.Equal(2, partial.AppliedMembers);
            Assert.Equal(old.Name, Assert.Single(partial.FailedMembers!));
            var root = await f.F.Sentinel();
            Assert.Equal("AclSync", root.Status!.Operation!.Kind);
            Assert.Equal(retry.Id, Assert.Single(root.Status.TopologyRetries!).Id);
            Assert.Equal(retry.UpdatedAt, root.Status.TopologyRetries![0].UpdatedAt);
            var files = await f.F.Acl();
            Assert.Equal(TimeSpan.FromSeconds(delay - 1), (await f.Run(Restart(), "db", 3)).RequeueAfter);
            Assert.Equal(attempt, client.Creates);
            Assert.Equal(root.Metadata.ResourceVersion, (await f.F.Sentinel()).Metadata.ResourceVersion);
            Assert.Equal(files.Metadata.ResourceVersion, (await f.F.Acl()).Metadata.ResourceVersion);
            f.Clock.Advance(delay - 1);
        }

        await f.Run(Restart(), "db");
        Assert.Null((await f.F.Sentinel()).Status!.TopologyRetries);
        Assert.Equal(3, client.Creates);
        var pod = await f.Read<V1Pod>(old.Name);
        Assert.NotEqual(old.PodUid, pod.Metadata.Uid);
        Assert.Equal(old.PvcName, pod.Spec.Volumes.Single(v => v.Name == "data").PersistentVolumeClaim.ClaimName);
        Assert.Equal(old.PvcUid, (await f.Read<V1PersistentVolumeClaim>(old.PvcName!)).Metadata.Uid);
        await f.F.ReadyPods();
        await f.Run(Restart(), "db", 2);
        await f.Run(f.User, "alice");
        Assert.Equal("Ready", (await f.F.Sentinel()).Status!.Phase);
        Assert.Equal(3, (await f.Read<ValkeyUser>("alice")).Status!.AppliedMembers);
    }

    [Fact]
    public async Task VoterRetryRechecksTheObservedClaimWithoutADataMemberExpectation()
    {
        using var f = new PeripheralFixture(cluster: false);
        await f.F.Bootstrap();
        var voter = (await f.F.Sentinel()).Status!.Members!.First(m => m.Tier == "Sentinel");
        await f.Client.DeleteAsync(await f.Read<V1Pod>(voter.Name));
        var client = new PodClient(f.Client, KubeApiException.Invalid("quota"));
        var controller = new ValkeySentinelReconciler(client, client.Scheme, probe: f.F, apiReader: f.Client,
            timeProvider: f.Clock, transport: f.F.Wire);
        Assert.Equal(TimeSpan.FromSeconds(5), (await f.Run(controller, "db")).RequeueAfter);
        Assert.Equal(voter.Name, Assert.Single((await f.F.Sentinel()).Status!.TopologyRetries!).TargetMember);
        await f.Run(controller, "db");
        Assert.Equal(1, client.Creates);
        f.Clock.Advance(5);
        await f.Run(controller, "db");
        Assert.Equal(2, client.Creates);
        Assert.Equal(voter.PvcUid, (await f.Read<V1PersistentVolumeClaim>(voter.PvcName!)).Metadata.Uid);
    }

    [Fact]
    public async Task FirstPodDeniedAfterClaimProjectionBacksOffAndHonorsPause()
    {
        using var f = new PeripheralFixture(cluster: false);
        await f.F.Turn();
        var client = new PodClient(f.Client, KubeApiException.Forbidden("quota"));
        var controller = new ValkeySentinelReconciler(client, client.Scheme, probe: f.F, apiReader: f.Client,
            timeProvider: f.Clock, transport: f.F.Wire);
        Assert.Equal(TimeSpan.FromSeconds(5), (await f.Run(controller, "db")).RequeueAfter);
        var claim = Assert.Single(await f.Client.ListAsync<V1PersistentVolumeClaim>());
        var root = await f.F.Sentinel();
        Assert.Equal("Bootstrap", Assert.Single(root.Status!.TopologyRetries!).Kind);
        await f.Run(controller, "db", 2);
        Assert.Equal(1, client.Creates);
        root = await f.F.Sentinel();
        root.Spec!.Maintenance.Paused = true;
        await f.Client.UpdateAsync(root);
        f.Clock.Advance(348);
        await f.Run(controller, "db");
        root = await f.F.Sentinel();
        Assert.Equal("Paused", root.Status!.Phase);
        Assert.Equal(1, client.Creates);
        Assert.Empty(await f.Client.ListAsync<V1Pod>());
        root.Spec!.Maintenance.Paused = false;
        await f.Client.UpdateAsync(root);
        await f.Run(controller, "db");
        Assert.Equal(3, (await f.Client.ListAsync<V1Pod>()).Count);
        Assert.Equal(claim.Metadata.Uid, (await f.Read<V1PersistentVolumeClaim>(claim.Metadata.Name)).Metadata.Uid);
    }

    [Fact]
    public async Task ScaleOutDenialKeepsOneClaimEvenWhenBindingNeedsAConsumer()
    {
        using var f = new PeripheralFixture(cluster: false);
        await f.F.Bootstrap();
        var root = await f.F.Sentinel();
        root.Spec!.ReadReplicas = 1;
        await f.Client.UpdateAsync(root);
        var client = new PodClient(f.Client, KubeApiException.Forbidden("quota"), denials: 2);
        var controller = new ValkeySentinelReconciler(client, client.Scheme, probe: f.F, apiReader: f.Client,
            timeProvider: f.Clock, transport: f.F.Wire);
        await f.Run(controller, "db");
        var claim = Assert.Single(await f.Client.ListAsync<V1PersistentVolumeClaim>(),
            p => p.Metadata.Labels[WorkloadLabels.Tier] == "reader");
        // Once observed, the new PVC UID is part of the next plan's expectations.
        await f.Run(controller, "db", 4);
        Assert.Equal(2, client.Creates);
        Assert.Equal(7, (await f.Client.ListAsync<V1PersistentVolumeClaim>()).Count);
        f.Clock.Advance(5);
        await f.Run(controller, "db");
        Assert.Equal(3, client.Creates);
        Assert.Equal(7, (await f.Client.ListAsync<V1Pod>()).Count);
        Assert.Equal(claim.Metadata.Uid, (await f.Read<V1PersistentVolumeClaim>(claim.Metadata.Name)).Metadata.Uid);
    }

    [Fact]
    public async Task TargetUidChangeAfterCheckpointPreventsCreation()
    {
        using var f = new PeripheralFixture(cluster: false);
        await f.F.Bootstrap();
        await LoseReplica(f);
        var live = await f.F.Sentinel();
        var snapshot = new ExecutionSnapshot(live, await new SentinelObserver(f.Client, f.F).ObserveAsync(live));
        var plan = Assert.IsType<PlanDecision.Execute>(snapshot.Plan(f.Clock.GetUtcNow(), new())).Plan;
        var reader = new PodClient(f.Client, new InvalidOperationException()) { TargetUid = "replacement" };
        var executor = new TransitionExecutor(new(f.Client, f.Clock), f.F.Wire, apiReader: reader);
        Assert.Equal(ExecutionStatus.PreconditionFailed, await executor.ExecuteAsync(snapshot, plan,
            InternalCredentialBundle.FromSecret(await f.F.Acl()), [], default));
        Assert.Equal(5, (await f.Client.ListAsync<V1Pod>()).Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UncertainPodPostRemainsFencedAfterRestartAndDeadline(bool serverError)
    {
        using var f = new PeripheralFixture(cluster: false);
        await f.F.Bootstrap();
        await LoseReplica(f);
        var client = new PodClient(f.Client, serverError
            ? new KubeApiException(System.Net.HttpStatusCode.InternalServerError, "server", "sensitive", null, null)
            : new TimeoutException());
        ValkeySentinelReconciler Restart() => new(client, client.Scheme, apiReader: f.Client, probe: f.F,
            timeProvider: f.Clock, transport: f.F.Wire);
        await f.Run(Restart(), "db");
        var op = (await f.F.Sentinel()).Status!.Operation!;
        Assert.Equal("Dispatched", op.Phase);
        f.Clock.Advance(348);
        await f.Run(Restart(), "db", 2);
        var status = (await f.F.Sentinel()).Status!;
        Assert.Equal("Dispatched", status.Operation!.Phase);
        Assert.Equal(op.Id, status.Operation.Id);
        Assert.Null(status.TopologyRetries);
        Assert.Equal(1, client.Creates);
    }

    [Theory]
    [InlineData("claim")]
    [InlineData("missing")]
    [InlineData("pod")]
    public async Task StaleObservationCannotAdoptAnotherUidOrReplaceAClaim(string change)
    {
        using var f = new PeripheralFixture(cluster: false);
        await f.F.Bootstrap();
        var old = await LoseReplica(f);
        var live = await f.F.Sentinel();
        var snapshot = new ExecutionSnapshot(live, await new SentinelObserver(f.Client, f.F).ObserveAsync(live));
        var plan = Assert.IsType<PlanDecision.Execute>(snapshot.Plan(f.Clock.GetUtcNow(), new())).Plan;
        var claim = await f.Read<V1PersistentVolumeClaim>(old.PvcName!);
        if (change == "pod")
        {
            await f.Client.CreateAsync(new V1Pod
            {
                Metadata = new() { Name = old.Name, NamespaceProperty = "ns", Labels = claim.Metadata.Labels }
            });
        }
        else
        {
            await f.Client.DeleteAsync(claim);
            if (change == "claim")
            {
                claim.Metadata = new() { Name = old.PvcName, NamespaceProperty = "ns", Labels = claim.Metadata.Labels };
                await f.Client.CreateAsync(claim);
                claim.Status = new() { Phase = "Bound" };
                await f.Client.Status().UpdateAsync(claim);
                Assert.NotEqual(old.PvcUid, claim.Metadata.Uid);
            }
        }

        var result = await f.Executor.ExecuteAsync(snapshot, plan, InternalCredentialBundle.FromSecret(await f.F.Acl()), [], default);
        Assert.Equal(ExecutionStatus.PreconditionFailed, result);
        Assert.Equal(change == "pod" ? 6 : 5, (await f.Client.ListAsync<V1Pod>()).Count);
        Assert.Equal(change == "missing" ? 5 : 6, (await f.Client.ListAsync<V1PersistentVolumeClaim>()).Count);
    }
}
