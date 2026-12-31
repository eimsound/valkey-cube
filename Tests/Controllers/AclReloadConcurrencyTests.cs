using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;
using Xunit;
using static ValkeyCube.Tests.Controllers.ValkeyUserReconcilerTests;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class AclReloadConcurrencyTests
{
    private static readonly string[] Names = ["alice", "bob", "carol", "dan", "eve"];

    [Theory]
    [InlineData(true, 6)]
    [InlineData(false, 3)]
    public async Task FiveOverlappingUsersShareOneLoadPerMemberUntilPasswordChanges(bool cluster, int members)
    {
        using var f = new PeripheralFixture(cluster: cluster);
        await f.F.Bootstrap();
        await BindUsers(f, Names[1..]);
        var wire = f.F.Wire;
        var load = wire.OnSend;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        wire.OnSend = async command =>
        {
            Assert.Equal("acl", command);
            entered.TrySetResult();
            await release.Task;
        };

        var first = f.Run(f.User, Names[0]);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var others = Names[1..].Select(name => f.Run(f.User, name)).ToArray();
        try { Assert.All(others, task => Assert.False(task.IsCompleted)); }
        finally { release.SetResult(); }
        await Task.WhenAll([first, .. others]);
        await f.F.Turn();
        foreach (var name in Names) await f.Run(f.User, name);
        Assert.Equal(members, wire.Sent.Count(c => c == "acl"));
        Assert.All(await f.Client.ListAsync<ValkeyUser>(), u => Assert.Null(u.Status!.AppliedRevision));

        var password = await f.Read<V1Secret>("password");
        password.Data["password"] = "changed"u8.ToArray();
        await f.Client.UpdateAsync(password);
        wire.OnSend = load;
        foreach (var name in Names) await f.Run(f.User, name);
        Assert.Equal(2 * members, wire.Sent.Count(c => c == "acl"));
        Assert.All(await f.Client.ListAsync<ValkeyUser>(), u => Assert.Equal(members, u.Status!.AppliedMembers));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AlternatingDeletionsCannotRestartTheProjectionDelay(bool disconnect)
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f, Names[1..]);
        foreach (var name in Names)
        {
            var user = await f.Read<ValkeyUser>(name);
            user.Spec!.DisconnectOnRevoke = disconnect;
            await f.Client.UpdateAsync(user);
        }
        foreach (var name in Names) await f.Run(f.User, name);
        foreach (var name in Names) await f.Client.DeleteAsync(await f.Read<ValkeyUser>(name));

        var wire = f.F.Wire;
        var load = wire.OnSend;
        wire.Sent.RemoveAll(command => command == "acl");
        wire.OnSend = null;
        wire.Killed = 1;
        async Task Drain()
        {
            foreach (var name in Names) await f.Run(f.User, name);
        }

        // Five independently queued keys, one desired file. Repeat at t=0,1,2,3,4,5.
        for (int second = 0; second < 6; second++)
        {
            await Drain();
            f.Clock.Advance(1);
        }
        // Only t=0 and t=2 are due. Each required disconnect has its own operation.
        Assert.Equal(2 * 6, wire.Sent.Count(c => c == "acl"));
        foreach (var name in Names)
            Assert.Equal(disconnect ? 12 : 0, wire.Sent.Count(c => c == $"kill {name}"));
        Assert.Equal(disconnect ? 60 : 0, f.F.Events.Events.Count(e => e.Reason == "AclSessionsKilled"));
        Assert.DoesNotContain(f.F.Events.Events, e => e.Reason == "AclAuthenticationDenied");
        var pending = await f.Client.ListAsync<ValkeyUser>();
        Assert.Equal(Names.Length, pending.Count);
        Assert.All(pending, u => Assert.NotEmpty(u.Metadata.Finalizers));

        wire.OnSend = load;
        wire.Killed = 0;
        await Drain();
        Assert.Equal(3 * 6, wire.Sent.Count(c => c == "acl"));
        Assert.Empty(await f.Client.ListAsync<ValkeyUser>());
        Assert.Equal(30, f.F.Events.Events.Count(e => e.Reason == "AclAuthenticationDenied"));
        foreach (var name in Names)
            Assert.Equal(disconnect ? 18 : 0, wire.Sent.Count(c => c == $"kill {name}"));
    }

    [Theory]
    [InlineData(true, 6, false)]
    [InlineData(false, 3, false)]
    [InlineData(true, 6, true)]
    [InlineData(false, 3, true)]
    public async Task DisableAndThreeDeletionsShareEachLoadButDisconnectEveryUser(bool cluster, int members, bool topologyFirst)
    {
        using var f = new PeripheralFixture(cluster: cluster);
        await f.F.Bootstrap();
        await BindUsers(f, Names[1..]);
        foreach (var name in Names) await f.Run(f.User, name);
        var alice = await f.Read<ValkeyUser>("alice");
        var revision = alice.Status!.AppliedRevision;
        alice.Spec!.Enabled = false;
        await f.Client.UpdateAsync(alice);
        foreach (var name in Names[1..4]) await f.Client.DeleteAsync(await f.Read<ValkeyUser>(name));

        var wire = f.F.Wire;
        var load = wire.OnSend;
        wire.Sent.RemoveAll(command => command == "acl");
        wire.OnSend = null;
        async Task Drain()
        {
            if (topologyFirst) await f.F.Turn();
            foreach (var name in Names.Reverse()) await f.Run(f.User, name);
            await f.F.Turn();
            foreach (var name in Names) await f.Run(f.User, name);
        }

        int attempts = 0;
        int previous = 0;
        foreach (int second in new[] { 0, 2, 6, 14, 24, 44, 64, 83, 84 })
        {
            f.Clock.Advance(second - previous);
            previous = second;
            if (second == 84) wire.OnSend = load;
            if (second != 83) attempts++;
            await Drain();
            Assert.Equal(attempts * members, wire.Sent.Count(c => c == "acl"));
            foreach (var name in Names[..4])
                Assert.Equal(attempts * members, wire.Sent.Count(c => c == $"kill {name}"));
            Assert.DoesNotContain("kill eve", wire.Sent);
            if (second == 84) break;
            Assert.Equal(revision, (await f.Read<ValkeyUser>("alice")).Status!.AppliedRevision);
            foreach (var name in Names[1..4]) Assert.NotEmpty((await f.Read<ValkeyUser>(name)).Metadata.Finalizers);
            Assert.DoesNotContain(f.F.Events.Events, e => e.Reason == "AclAuthenticationDenied");
        }
        Assert.Equal(4 * members, f.F.Events.Events.Count(e => e.Reason == "AclAuthenticationDenied"));
        Assert.Equal(2, (await f.Client.ListAsync<ValkeyUser>()).Count);
        var status = (await f.Read<ValkeyUser>("alice")).Status!;
        Assert.NotEqual(revision, status.AppliedRevision);
        Assert.Equal(members, status.AppliedMembers);
    }

    [Theory]
    [InlineData(true, 6)]
    [InlineData(false, 3)]
    public async Task OverlappingDeletesRetryFailedKillWithoutReloadingMatchingMembers(bool cluster, int members)
    {
        using var f = new PeripheralFixture(cluster: cluster);
        await f.F.Bootstrap();
        await BindUsers(f, Names[1..4]);
        foreach (var name in Names[..4]) await f.Run(f.User, name);
        var alice = await f.Read<ValkeyUser>("alice");
        alice.Spec!.Enabled = false;
        await f.Client.UpdateAsync(alice);
        foreach (var name in Names[1..4]) await f.Client.DeleteAsync(await f.Read<ValkeyUser>(name));

        var wire = f.F.Wire;
        wire.Sent.RemoveAll(command => command == "acl");
        var load = wire.OnSend!;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        wire.OnSend = async command =>
        {
            entered.TrySetResult();
            await release.Task;
        };

        var first = f.Run(f.User, "bob");
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var others = new[] { "alice", "carol", "dan" }.Select(name => f.Run(f.User, name)).ToArray();
        try { Assert.All(others, task => Assert.False(task.IsCompleted)); }
        finally { release.SetResult(); }
        await Task.WhenAll([first, .. others]);
        foreach (var name in Names[..4]) await f.Run(f.User, name);
        Assert.Equal(members, wire.Sent.Count(c => c == "acl"));
        foreach (var name in Names[..4]) Assert.Equal(members, wire.Sent.Count(c => c == $"kill {name}"));
        Assert.Equal(4, (await f.Client.ListAsync<ValkeyUser>()).Count);

        f.Clock.Advance(2);
        wire.OnSend = command => command == "kill dan"
            ? throw new Resp3ServerException(new Resp3Value.SimpleError("ERR rejected")) : load(command);
        foreach (var name in Names[..4]) await f.Run(f.User, name);
        Assert.NotEmpty((await f.Read<ValkeyUser>("dan")).Metadata.Finalizers);
        Assert.Equal(2, (await f.Client.ListAsync<ValkeyUser>()).Count);
        wire.OnSend = load;
        await f.Run(f.User, "dan");
        Assert.Equal("alice", Assert.Single(await f.Client.ListAsync<ValkeyUser>()).Metadata.Name);
        Assert.Equal(2 * members, wire.Sent.Count(c => c == "acl"));
        Assert.Equal(3 * members, wire.Sent.Count(c => c == "kill dan"));
    }
}
