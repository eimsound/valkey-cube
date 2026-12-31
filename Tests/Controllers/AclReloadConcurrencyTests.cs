using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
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
        wire.Sent.Clear();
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
        Assert.Equal(2 * 6 * (disconnect ? Names.Length : 1), wire.Sent.Count(c => c == "acl"));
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
        Assert.Empty(await f.Client.ListAsync<ValkeyUser>());
        Assert.Equal(30, f.F.Events.Events.Count(e => e.Reason == "AclAuthenticationDenied"));
        foreach (var name in Names)
            Assert.Equal(disconnect ? 18 : 0, wire.Sent.Count(c => c == $"kill {name}"));
    }
}
