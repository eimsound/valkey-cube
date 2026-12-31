using System.Text;
using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using Xunit;
using static ValkeyCube.Tests.Controllers.ValkeyUserReconcilerTests;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class AclRevocationTests
{
    private static async Task Apply(PeripheralFixture f)
    {
        await f.F.Bootstrap();
        await BindUsers(f);
        await f.Run(f.User, "alice");
        f.F.Wire.Sent.Clear();
    }

    [Theory]
    [InlineData("ERR No such user 'alice'", false, false, true)]
    [InlineData("ERR No such user", false, false, true)]
    [InlineData("ERR No such user 'alice'", true, false, false)]
    [InlineData("ERR No such user 'alice'", false, true, false)]
    [InlineData("ERR No such user 'other'", false, false, false)]
    [InlineData("ERR No such user 'alice' extra", false, false, false)]
    [InlineData("NOPERM No such user 'alice'", false, false, false)]
    public async Task OnlyConfirmedAbsenceReleasesDeletion(string error, bool exists, bool connected, bool released)
    {
        using var f = new PeripheralFixture();
        await Apply(f);
        await f.Client.DeleteAsync(await f.Read<ValkeyUser>("alice"));
        var wire = f.F.Wire;
        var load = wire.OnSend!;
        if (exists) wire.Lookup = new(false, ["off"], [], "-@all", "", "", []);
        wire.LiveSession = connected;
        wire.OnSend = command => command == "kill alice"
            ? throw new Resp3ServerException(new Resp3Value.SimpleError(error)) : load(command);
        await f.Run(f.User, "alice");
        Assert.Equal(released, (await f.Client.ListAsync<ValkeyUser>()).Count == 0);
        Assert.Equal(released ? "Succeeded" : "Failed", (await f.F.Cluster()).Status!.Operation!.Phase);
        Assert.DoesNotContain(f.F.Events.Events, e => e.Reason == "AclSessionsKilled");
        if (released)
        {
            Assert.Equal(6, wire.Sent.Count(c => c == "clients alice"));
            Assert.Equal(6, f.F.Events.Events.Count(e => e.Reason == "AclSessionsAbsent"));
            Assert.Equal(6, f.F.Events.Events.Count(e => e.Reason == "AclAuthenticationDenied"));
        }
        else
        {
            Assert.NotEmpty((await f.Read<ValkeyUser>("alice")).Metadata.Finalizers);
            Assert.DoesNotContain(f.F.Events.Events, e => e.Reason == "AclAuthenticationDenied");
            if (!exists && !connected) Assert.DoesNotContain("getuser alice", wire.Sent);
        }
    }

    [Theory]
    [InlineData("acl")]
    [InlineData("getuser alice")]
    [InlineData("clients alice")]
    [InlineData("disable")]
    public async Task MissingUserOutsideDeletedUserKillFailsClosed(string failure)
    {
        using var f = new PeripheralFixture();
        await Apply(f);
        var user = await f.Read<ValkeyUser>("alice");
        if (failure == "disable")
        {
            user.Spec!.Enabled = false;
            await f.Client.UpdateAsync(user);
        }
        else await f.Client.DeleteAsync(user);
        var load = f.F.Wire.OnSend!;
        f.F.Wire.OnSend = command => command == "kill alice" || command == failure
            ? throw new Resp3ServerException(new Resp3Value.SimpleError("ERR No such user 'alice'")) : load(command);
        await f.Run(f.User, "alice");
        Assert.Equal("Failed", (await f.F.Cluster()).Status!.Operation!.Phase);
        var current = await f.Read<ValkeyUser>("alice");
        Assert.NotEmpty(current.Metadata.Finalizers);
        Assert.Equal(user.Status!.AppliedRevision, current.Status!.AppliedRevision);
        if (failure == "disable") Assert.DoesNotContain("getuser alice", f.F.Wire.Sent);
    }

    [Fact]
    public async Task MissingAclSecretCannotProveRevocationWhileDataPodsExist()
    {
        using var f = new PeripheralFixture();
        await Apply(f);
        await f.Client.DeleteAsync(await f.Read<ValkeyUser>("alice"));
        await f.Client.DeleteAsync(await f.F.Acl());
        await f.Run(f.User, "alice");
        Assert.NotEmpty((await f.Read<ValkeyUser>("alice")).Metadata.Finalizers);
        Assert.Empty(f.F.Wire.Sent);
    }

    [Fact]
    public async Task TopologyFirstDisableWithoutDisconnectConfirmsOnlyLoginDenial()
    {
        using var f = new PeripheralFixture();
        await Apply(f);
        var user = await f.Read<ValkeyUser>("alice");
        user.Spec!.Enabled = false;
        user.Spec.DisconnectOnRevoke = false;
        await f.Client.UpdateAsync(user);
        await f.F.Turn();
        await f.Run(f.User, "alice", 2);
        Assert.Equal(6, f.F.Events.Events.Count(e => e.Reason == "AclAuthenticationDenied"));
        Assert.DoesNotContain(f.F.Events.Events, e => e.Reason == "AclSessionsKilled");
        Assert.DoesNotContain("kill alice", f.F.Wire.Sent);
    }

    [Fact]
    public async Task LaggingMountRetriesOnlyStaleMemberAndSeparatesKicksFromAclConfirmation()
    {
        using var f = new PeripheralFixture();
        await Apply(f);
        var user = await f.Read<ValkeyUser>("alice");
        user.Spec!.Enabled = false;
        await f.Client.UpdateAsync(user);
        f.F.StaleAcls[1] = Encoding.UTF8.GetString((await f.F.Acl()).Data["users.acl"]);
        f.F.Wire.Killed = 2;
        await f.Run(f.User, "alice");
        Assert.Equal(5, (await f.Read<ValkeyUser>("alice")).Status!.AppliedMembers);
        var events = f.F.Events.Events;
        Assert.Equal(6, events.Count(e => e.Reason == "AclSessionsKilled" && e.Message.Contains("killed=2")));
        var verified = events.Where(e => e.Reason == "AclAuthenticationDenied").ToArray();
        Assert.Equal(5, verified.Length);
        var version = (await f.F.Acl()).Metadata.ResourceVersion;
        Assert.All(verified, e =>
        {
            Assert.Contains($"aclSecretVersion={version}", e.Message);
            Assert.Contains($"confirmedAt={f.Clock.GetUtcNow():O}", e.Message);
            Assert.DoesNotContain("db-vkc-s0-1", e.Message);
            Assert.DoesNotContain("initial", e.Message);
            Assert.DoesNotContain(AclUserSelection.Hash("initial"), e.Message);
        });
        f.F.Wire.Killed = 0;
        f.Clock.Advance(2);
        f.F.Wire.OnSend = command =>
        {
            if (command == "acl") f.F.StaleAcls.Clear();
            return Task.CompletedTask;
        };
        await f.Run(f.User, "alice");
        Assert.Equal(7, f.F.Wire.Sent.Count(c => c == "acl"));
        Assert.Equal(12, f.F.Wire.Sent.Count(c => c == "kill alice"));
        Assert.Equal(6, f.F.Events.Events.Count(e => e.Reason == "AclSessionsKilled"));
        Assert.Contains(f.F.Events.Events, e => e.Reason == "AclAuthenticationDenied" &&
            e.Message.Contains("db-vkc-s0-1") && e.Message.Contains($"confirmedAt={f.Clock.GetUtcNow():O}"));
    }

    [Fact]
    public async Task ProlongedProjectionLagSharesBoundedBackoffAndNeverConfirmsStaleMounts()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f);
        var load = f.F.Wire.OnSend;
        f.F.Wire.OnSend = null;
        foreach (var advance in new[] { 0, 2, 4, 8, 10 })
        {
            f.Clock.Advance(advance);
            await f.Run(f.User, "alice");
        }
        Assert.Equal(30, f.F.Wire.Sent.Count(c => c == "acl"));
        f.Clock.Advance(19);
        await f.F.Turn();
        await f.Run(f.User, "alice");
        Assert.Equal(30, f.F.Wire.Sent.Count(c => c == "acl"));
        Assert.Equal(0, (await f.Read<ValkeyUser>("alice")).Status!.AppliedMembers);
        f.Clock.Advance(1);
        f.F.Wire.OnSend = load;
        await f.Run(f.User, "alice");
        Assert.Equal(36, f.F.Wire.Sent.Count(c => c == "acl"));
        Assert.Equal(6, (await f.Read<ValkeyUser>("alice")).Status!.AppliedMembers);
    }

    [Fact]
    public async Task StatusRevisionDependsOnSecretVersionWithoutEncodingPassword()
    {
        using var f = new PeripheralFixture();
        await Apply(f);
        var selection = await AclUserSelection.ReadAsync(f.Client, f.F.Target, default);
        var app = Assert.Single(selection.Applications);
        var revision = (await f.Read<ValkeyUser>("alice")).Status!.AppliedRevision;
        Assert.Equal(revision, selection.Revision(f.F.Target.Uid, app with { Password = "different" }));
    }
}
