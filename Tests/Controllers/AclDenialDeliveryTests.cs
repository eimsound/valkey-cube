using System.Text;
using ControllerRuntime.Client;
using ControllerRuntime.Recorder;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Controllers.ValkeyUserReconcilerTests;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class AclDenialDeliveryTests
{
    internal const string Reason = "AclAuthenticationDenied";

    internal static void AssertDelivered(IEnumerable<Corev1Event> events, ValkeyUser[] users, string[] members)
    {
        var denials = events.Where(e => e.Reason == Reason).ToArray();
        Assert.Equal(users.Length * members.Length, denials.Length);
        Assert.Equal(denials.Length, denials.Select(e => e.Metadata.Name).Distinct().Count());
        foreach (var user in users)
        {
            var meta = user.Metadata;
            foreach (var member in members)
            {
                var evt = Assert.Single(denials, e => e.InvolvedObject.Uid == meta.Uid &&
                    e.Message.StartsWith($"member={member} ", StringComparison.Ordinal));
                Assert.Equal(1, evt.Count);
                Assert.Equal("Normal", evt.Type);
                Assert.Equal(user.Kind, evt.InvolvedObject.Kind);
                Assert.Equal(meta.Name, evt.InvolvedObject.Name);
                Assert.Equal(meta.NamespaceProperty, evt.Metadata.NamespaceProperty);
                Assert.Equal(meta.ResourceVersion, evt.InvolvedObject.ResourceVersion);
                Assert.EndsWith($" userVersion={meta.ResourceVersion}", evt.Message);
                Assert.Contains(" confirmedAt=", evt.Message);
                Assert.Contains(" aclSecretVersion=", evt.Message);
            }
        }
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task PendingMemberSurvivesRestartAndLostCreateResponse(bool deleting, bool lostResponse)
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f);
        await f.Run(f.User, "alice");
        var user = await f.Read<ValkeyUser>("alice");
        if (deleting) await f.Client.DeleteAsync(user);
        else
        {
            user.Spec!.Enabled = false;
            await f.Client.UpdateAsync(user);
        }
        var revoked = await f.Read<ValkeyUser>("alice");
        var fault = new EventFailureClient(f.Client, Reason, lostResponse,
            evt => evt.Message.StartsWith("member=db-vkc-s0-1 ", StringComparison.Ordinal));
        var controller = new ValkeyUserReconciler(fault, fault.Scheme, null, f.Client, f.Coordinator, f.F, clock: f.Clock);
        f.F.Wire.Sent.Clear();
        var at = f.Clock.GetUtcNow();
        await f.Run(controller, "alice", 2);
        var pending = await f.Read<ValkeyUser>("alice");
        Assert.NotEmpty(pending.Metadata.Finalizers);
        Assert.Equal(user.Status!.AppliedRevision, pending.Status!.AppliedRevision);
        Assert.Equal(5, pending.Status.DeniedMembers!.Count);
        Assert.Equal("db-vkc-s0-1", Assert.Single(pending.Status.PendingDenials!).Member);
        Assert.Equal(2, fault.Attempts.Count);
        Assert.Single(fault.Attempts.Distinct());
        Assert.Equal(lostResponse ? 6 : 5, (await f.Denials()).Length);
        f.Clock.Advance(30);
        await f.Run(f.User, "alice", 3);
        var events = await f.Denials();
        AssertDelivered(events, [revoked], (await f.Client.ListAsync<V1Pod>()).Select(p => p.Metadata.Name).ToArray());
        Assert.All(events, e => Assert.Contains($"confirmedAt={at:O}", e.Message));
        Assert.Equal(6, f.F.Wire.Sent.Count(x => x == "acl"));
        if (deleting) Assert.Empty(await f.Client.ListAsync<ValkeyUser>());
        else
        {
            var applied = (await f.Read<ValkeyUser>("alice")).Status!;
            Assert.Null(applied.PendingDenials);
            Assert.NotEqual(user.Status.AppliedRevision, applied.AppliedRevision);
            foreach (var evt in events) await f.Client.DeleteAsync(evt);
            await f.Run(f.User, "alice");
            Assert.Empty(await f.Denials());
        }
    }

    [Fact]
    public async Task DeletionKeepsUndeliveredDisableEvidenceWithoutDelayingRemovalFromTheAcl()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f);
        await f.Run(f.User, "alice");
        var user = await f.Read<ValkeyUser>("alice");
        user.Spec!.Enabled = false;
        await f.Client.UpdateAsync(user);
        var disabled = await f.Read<ValkeyUser>("alice");
        var fault = new EventFailureClient(f.Client, Reason, false,
            e => e.InvolvedObject.ResourceVersion == disabled.Metadata.ResourceVersion);
        var controller = new ValkeyUserReconciler(fault, fault.Scheme, null, f.Client, f.Coordinator, f.F, clock: f.Clock);
        f.F.Wire.Sent.Clear();
        await f.Run(controller, "alice");
        var disabledSecret = (await f.F.Acl()).Metadata.ResourceVersion;
        await f.Client.DeleteAsync(await f.Read<ValkeyUser>("alice"));
        var deleted = await f.Read<ValkeyUser>("alice");
        await f.Run(controller, "alice");
        var pending = await f.Read<ValkeyUser>("alice");
        Assert.NotEmpty(pending.Metadata.Finalizers);
        Assert.Equal(6, pending.Status!.PendingDenials!.Count);
        Assert.Equal(6, pending.Status.DeniedMembers!.Count);
        Assert.DoesNotContain("user alice ", Encoding.UTF8.GetString((await f.F.Acl()).Data["users.acl"]));
        await f.Run(f.User, "alice");
        Assert.Empty(await f.Client.ListAsync<ValkeyUser>());
        Assert.Equal(12, f.F.Wire.Sent.Count(c => c == "acl"));
        var events = await f.Denials();
        Assert.Equal(12, events.Length);
        var members = (await f.Client.ListAsync<V1Pod>()).Select(p => p.Metadata.Name).ToArray();
        var first = events.Where(e => e.InvolvedObject.ResourceVersion == disabled.Metadata.ResourceVersion).ToArray();
        AssertDelivered(first, [disabled], members);
        Assert.All(first, e => Assert.Contains($"aclSecretVersion={disabledSecret} ", e.Message));
        AssertDelivered(events.Except(first), [deleted], members);
        Assert.DoesNotContain(f.F.Events.Events, e => e.Reason == Reason);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task MixedRevocationsSurviveRecorderAggregationAndStaggeredProjection(bool cluster, bool disconnectDisabled)
    {
        using var f = new PeripheralFixture(cluster: cluster);
        await f.F.Bootstrap();
        await BindUsers(f, "bob", "carol", "dan", "eve");
        var bob = await f.Read<ValkeyUser>("bob");
        bob.Spec!.DisconnectOnRevoke = false;
        await f.Client.UpdateAsync(bob);
        string[] names = ["alice", "bob", "carol", "dan", "eve"];
        foreach (var name in names) await f.Run(f.User, name);
        var old = Encoding.UTF8.GetString((await f.F.Acl()).Data["users.acl"]);
        var alice = await f.Read<ValkeyUser>("alice");
        alice.Spec!.Enabled = false;
        alice.Spec.DisconnectOnRevoke = disconnectDisabled;
        await f.Client.UpdateAsync(alice);
        foreach (var name in names[1..4]) await f.Client.DeleteAsync(await f.Read<ValkeyUser>(name));
        var revoked = (await f.Client.ListAsync<ValkeyUser>()).Where(u => u.Metadata.Name != "eve").ToArray();
        var members = (await f.Client.ListAsync<V1Pod>()).Where(p => p.Metadata.Labels[WorkloadLabels.Tier] != "sentinel")
            .Select(p => p.Metadata.Name).ToArray();

        using var recorder = new KubeEventRecorder(f.Client, "valkeyuser-controller", new EventRecorderOptions());
        for (int i = 0; i < 16; i++)
            await recorder.EventAsync(alice, "Normal", "AclSessionsKilled", $"member=pod-{i}");
        Assert.Contains(await f.Client.ListAsync<Corev1Event>(), e => e.Count > 1);
        var controller = new ValkeyUserReconciler(f.Client, ((IKubeClient)f.Client).Scheme,
            null, f.Client, f.Coordinator, f.F, recorder, clock: f.Clock);
        async Task Drain()
        {
            // An enabled sibling and a deleting user can both precede the disabled key.
            foreach (var name in names.Reverse()) await f.Run(controller, name);
            await f.F.Turn();
            foreach (var name in names) await f.Run(controller, name);
        }

        var wire = f.F.Wire;
        wire.Sent.Clear();
        var load = wire.OnSend!;
        wire.OnSend = null;
        foreach (var delay in new[] { 0, 2, 4, 8 })
        {
            f.Clock.Advance(delay);
            await Drain();
            Assert.Empty(await f.Denials());
        }
        f.F.StaleAcls[1] = old;
        wire.OnSend = load;
        foreach (var delay in new[] { 10, 20, 20, 20 })
        {
            f.Clock.Advance(delay);
            await Drain();
        }
        wire.OnSend = command =>
        {
            if (command == "acl") f.F.StaleAcls.Clear();
            return load(command);
        };
        f.Clock.Advance(2.7);
        await Drain();
        Assert.Equal(5, (await f.Client.ListAsync<ValkeyUser>()).Count);
        f.Clock.Advance(17.3);
        await Drain();
        await Drain();
        Assert.Equal(2, (await f.Client.ListAsync<ValkeyUser>()).Count);
        AssertDelivered(await f.Denials(), revoked, members);
        Assert.InRange(wire.Sent.Count(c => c == "acl"), 1, cluster ? 42 : 19);
        Assert.DoesNotContain("kill bob", wire.Sent);
        Assert.DoesNotContain("kill eve", wire.Sent);
        Assert.Equal(disconnectDisabled, wire.Sent.Contains("kill alice"));
        Assert.Contains("kill carol", wire.Sent);
        Assert.Contains("kill dan", wire.Sent);
    }

    [Fact]
    public async Task RecorderBurstCannotSuppressDenialsAndDeletionGetsItsOwnVersion()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f);
        await f.Run(f.User, "alice");
        var user = await f.Read<ValkeyUser>("alice");
        using var recorder = new KubeEventRecorder(f.Client, "valkeyuser-controller", new EventRecorderOptions { Burst = 1 });
        await recorder.EventAsync(user, "Normal", "AclSessionsKilled", "member=first");
        await recorder.EventAsync(user, "Normal", "AclSessionsKilled", "member=second");
        Assert.Single(await f.Client.ListAsync<Corev1Event>());
        var controller = new ValkeyUserReconciler(f.Client, ((IKubeClient)f.Client).Scheme,
            null, f.Client, f.Coordinator, f.F, recorder, clock: f.Clock);
        user.Spec!.Enabled = false;
        await f.Client.UpdateAsync(user);
        var disabled = await f.Read<ValkeyUser>("alice");
        await f.Run(controller, "alice", 2);
        await f.Client.DeleteAsync(await f.Read<ValkeyUser>("alice"));
        var deleted = await f.Read<ValkeyUser>("alice");
        await f.Run(controller, "alice");
        var events = await f.Denials();
        Assert.Equal(12, events.Length);
        foreach (var version in new[] { disabled, deleted })
            AssertDelivered(events.Where(e => e.InvolvedObject.ResourceVersion == version.Metadata.ResourceVersion),
                [version], (await f.Client.ListAsync<V1Pod>()).Select(p => p.Metadata.Name).ToArray());
    }
}
