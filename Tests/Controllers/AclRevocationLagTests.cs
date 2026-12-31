using System.Text;
using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using Xunit;
using static ValkeyCube.Tests.Controllers.ValkeyUserReconcilerTests;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class AclRevocationLagTests
{
    [Fact]
    public async Task StaggeredMountsConfirmDenialOnlyAfterEachMemberReloads()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f, "bob", "carol", "dan", "eve");
        await f.Run(f.User, "alice");
        var enabled = Encoding.UTF8.GetString((await f.F.Acl()).Data["users.acl"]);
        var alice = await f.Read<ValkeyUser>("alice");
        var previous = alice.Status!.AppliedRevision;
        Assert.NotNull(previous);
        alice.Spec!.Enabled = false;
        await f.Client.UpdateAsync(alice);

        var wire = f.F.Wire;
        wire.Sent.Clear();
        var load = wire.OnSend!;
        wire.OnSend = null;
        wire.Killed = 1;
        var start = f.Clock.GetUtcNow();
        async Task TurnAt(int seconds)
        {
            f.Clock.Advance(seconds - (int)(f.Clock.GetUtcNow() - start).TotalSeconds);
            await f.Run(f.User, "alice");
            await f.F.Turn();
            foreach (var sibling in new[] { "bob", "carol", "dan", "eve" })
                await f.Run(f.User, sibling);
        }

        await TurnAt(0);
        Assert.Equal(6, f.F.Events.Events.Count(e => e.Reason == "AclSessionsKilled"));
        wire.Killed = 0;
        foreach (var second in new[] { 2, 6, 14, 24, 44, 64 }) await TurnAt(second);

        // Projection alone does not update live permissions. Five mounts are
        // current at 78s, the last at 99s. Only LOAD uses the new file.
        f.F.StaleAcls[1] = enabled;
        wire.OnSend = load;
        await TurnAt(78);
        Assert.Equal(42, wire.Sent.Count(c => c == "acl"));
        Assert.DoesNotContain(f.F.Events.Events, e => e.Reason == "AclAuthenticationDenied");
        Assert.Equal(previous, (await f.Read<ValkeyUser>("alice")).Status!.AppliedRevision);

        await TurnAt(84);
        Assert.Equal(48, wire.Sent.Count(c => c == "acl"));
        Assert.Equal(5, f.F.Events.Events.Count(e => e.Reason == "AclAuthenticationDenied"));
        wire.OnSend = command =>
        {
            if (command == "acl") f.F.StaleAcls.Clear();
            return load(command);
        };
        await TurnAt(99);
        var pending = (await f.Read<ValkeyUser>("alice")).Status!;
        Assert.Equal(previous, pending.AppliedRevision);
        Assert.Equal(5, pending.AppliedMembers);
        Assert.DoesNotContain(f.F.Events.Events, e => e.Reason == "AclAuthenticationDenied" && e.Message.Contains("db-vkc-s0-1"));

        await TurnAt(104);
        Assert.Equal(49, wire.Sent.Count(c => c == "acl"));
        Assert.Equal(6, f.F.Events.Events.Count(e => e.Reason == "AclSessionsKilled"));
        Assert.Contains(f.F.Events.Events, e => e.Reason == "AclAuthenticationDenied" && e.Message.Contains("db-vkc-s0-1") &&
            e.Message.Contains($"confirmedAt={f.Clock.GetUtcNow():O}"));
        var applied = (await f.Read<ValkeyUser>("alice")).Status!;
        Assert.NotEqual(previous, applied.AppliedRevision);
        Assert.Equal(6, applied.AppliedMembers);
    }
}
