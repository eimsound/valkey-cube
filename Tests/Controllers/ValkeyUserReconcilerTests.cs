using System.Text;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using Xunit;
using k8s.Models;
using static ValkeyCube.Tests.Controllers.PeripheralFixture;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class ValkeyUserReconcilerTests
{
    private static async Task Create(PeripheralFixture f, string name = "alice")
    {
        await f.Client.CreateAsync(new V1Secret { Metadata = Meta("password"), Data = new Dictionary<string, byte[]> { ["password"] = "initial"u8.ToArray() } });
        await f.Client.CreateAsync(new ValkeyUser
        {
            Metadata = Meta(name),
            Spec = new()
            {
                TargetRef = new() { Kind = f.F.Target.Names.Kind, Name = "db" },
                Username = "alice",
                PasswordSecretRef = new() { Name = "password" },
                AclRules = ["~app:*", "+get"]
            }
        });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RotateDisableAndDelete(bool cluster)
    {
        using var f = new PeripheralFixture(cluster: cluster);
        await f.F.Bootstrap();
        await Create(f);
        Task<ValkeyUser> Read() => f.Read<ValkeyUser>("alice");
        await f.Run(f.User, "alice");
        Assert.Contains("valkey.valkey-cube.io/user-finalizer", (await Read()).Metadata.Finalizers);
        await f.Run(f.User, "alice");
        Assert.Equal("target", (await Read()).Status!.TargetUid);
        await f.Run(f.User, "alice");
        var user = await Read();
        Assert.NotNull(user.Status!.AppliedRevision);
        Assert.Equal(cluster ? 6 : 3, user.Status.AppliedMembers);
        Assert.Contains("acl", f.F.Wire.Sent);
        await f.Run(f.User, "alice");
        Assert.Equal(user.Metadata.ResourceVersion, (await Read()).Metadata.ResourceVersion);
        var secret = await f.Read<V1Secret>("password");
        secret.Data["password"] = "rotated"u8.ToArray();
        await f.Client.UpdateAsync(secret);
        await f.Run(f.User, "alice");
        var rotated = await Read();
        Assert.NotEqual(user.Status.AppliedRevision, rotated.Status!.AppliedRevision);
        rotated.Spec!.Enabled = false;
        await f.Client.UpdateAsync(rotated);
        await f.Run(f.User, "alice");
        Assert.Contains("user alice off", Encoding.UTF8.GetString((await f.F.Acl()).Data["users.acl"]));
        Assert.Contains("kill alice", f.F.Wire.Sent);
        f.F.Wire.Sent.RemoveAll(x => x == "kill alice");
        await f.Client.DeleteAsync(await Read());
        if (cluster)
        {
            await f.Pause(true);
            await f.Run(f.User, "alice");
            Assert.NotEmpty((await Read()).Metadata.Finalizers);
            Assert.DoesNotContain("kill alice", f.F.Wire.Sent);
            await f.Pause(false);
        }
        await f.Run(f.User, "alice");
        Assert.Contains("kill alice", f.F.Wire.Sent);
        Assert.DoesNotContain("user alice ", Encoding.UTF8.GetString((await f.F.Acl()).Data["users.acl"]));
        Assert.Empty(await f.Client.ListAsync<ValkeyUser>());
    }

    [Theory]
    [InlineData("missing", "PasswordUnavailable")]
    [InlineData("empty", "PasswordUnavailable")]
    [InlineData("malformed", "PasswordUnavailable")]
    [InlineData("duplicate", "DuplicateUsername")]
    [InlineData("mismatch", "TargetUidMismatch")]
    [InlineData("invalid", "InvalidAclPolicy")]
    public async Task RejectedSiblingDoesNotCauseAclDrift(string mode, string reason)
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await Create(f);
        var spec = (await f.Read<ValkeyUser>("alice")).Spec!.DeepCopy();
        if (mode != "duplicate") spec.Username = "bob";
        if (mode == "invalid") spec.AclRules = ["+@all"];
        if (mode is "missing" or "empty" or "malformed") spec.PasswordSecretRef.Name = "bob-password";
        if (mode is "empty" or "malformed")
            await f.Client.CreateAsync(new V1Secret
            {
                Metadata = Meta("bob-password"),
                Data = new Dictionary<string, byte[]> { ["password"] = mode == "empty" ? [] : [255] }
            });
        var bob = new ValkeyUser { Metadata = Meta("bob"), Spec = spec };
        await f.Client.CreateAsync(bob);
        if (mode == "mismatch")
        {
            bob.Status = new() { TargetUid = "previous" };
            await f.Client.Status().UpdateAsync(bob);
        }
        await f.Run(f.User, "bob", 2);
        var rejected = (await f.Read<ValkeyUser>("bob")).Status!;
        Assert.Equal(reason, rejected.Conditions![0].Reason);
        if (mode is "invalid" or "duplicate") Assert.Null(rejected.TargetUid);

        await f.Run(f.User, "alice", 3);
        var applied = (await f.Read<ValkeyUser>("alice")).Status!;
        Assert.NotNull(applied.AppliedRevision);
        Assert.Contains(applied.Conditions!, c => c.Type == "Ready" && c.Status == "True");
        int loads = f.F.Wire.Sent.Count(c => c == "acl");
        Assert.Equal(6, loads);
        await f.F.Turn();
        await f.Run(f.User, "alice", 2);
        Assert.Equal(applied.AppliedRevision, (await f.Read<ValkeyUser>("alice")).Status!.AppliedRevision);
        Assert.Equal(loads, f.F.Wire.Sent.Count(c => c == "acl"));
        var cluster = await f.F.Cluster();
        Assert.Equal("Ready", cluster.Status!.Phase);
        var topology = await new ClusterObserver(f.Client, f.F).ObserveAsync(cluster);
        Assert.Single(topology.Artifacts.Users, u => !u.PasswordAvailable);
        Assert.All(topology.Shards.SelectMany(s => s.Members), m => Assert.False(m.Live!.AclDrifted));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DeletingDuplicateNeverRevokesWinner(bool previouslyBound)
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await Create(f, "alice-1");
        await f.Run(f.User, "alice-1", 3);
        var winner = await f.Read<ValkeyUser>("alice-1");
        await f.Client.CreateAsync(new ValkeyUser { Metadata = Meta("alice-2"), Spec = winner.Spec!.DeepCopy() });
        await f.Run(f.User, "alice-2", 2);
        var loser = await f.Read<ValkeyUser>("alice-2");
        Assert.Equal("DuplicateUsername", loser.Status!.Conditions![0].Reason);
        Assert.Null(loser.Status.TargetUid);
        Assert.Contains("valkey.valkey-cube.io/user-finalizer", loser.Metadata.Finalizers);
        if (previouslyBound)
        {
            loser.Status.TargetUid = winner.Status!.TargetUid;
            await f.Client.Status().UpdateAsync(loser);
        }
        int loads = f.F.Wire.Sent.Count(c => c == "acl");
        await f.Client.DeleteAsync(loser);
        await f.Run(f.User, "alice-2");
        Assert.Equal("alice-1", Assert.Single(await f.Client.ListAsync<ValkeyUser>()).Metadata.Name);
        Assert.DoesNotContain("kill alice", f.F.Wire.Sent);
        Assert.Equal(loads, f.F.Wire.Sent.Count(c => c == "acl"));
        Assert.Contains("user alice on", Encoding.UTF8.GetString((await f.F.Acl()).Data["users.acl"]));
    }

    [Fact]
    public async Task DuplicateAndInvalidPasswordNeverReplaceWinner()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await Create(f);
        await f.Run(f.User, "alice", 3);
        var original = await f.Read<ValkeyUser>("alice");
        await f.Client.CreateAsync(new ValkeyUser { Metadata = Meta("other"), Spec = original.Spec!.DeepCopy() });
        await f.Run(f.User, "other", 2);
        Assert.Equal("DuplicateUsername", (await f.Read<ValkeyUser>("other")).Status!.Conditions![0].Reason);
        await f.Run(f.User, "alice");
        Assert.Equal(original.Metadata.ResourceVersion, (await f.Read<ValkeyUser>("alice")).Metadata.ResourceVersion);
        var password = await f.Read<V1Secret>("password");
        password.Data["password"] = [255];
        await f.Client.UpdateAsync(password);
        await f.Run(f.User, "alice");
        Assert.Equal("PasswordUnavailable", (await f.Read<ValkeyUser>("alice")).Status!.Conditions![0].Reason);
    }

    [Theory]
    [InlineData("gone")]
    [InlineData("recreated")]
    [InlineData("empty")]
    public async Task PausedTargetLocksUidAndDeletionDoesNotDeadlock(string mode)
    {
        using var f = new PeripheralFixture();
        await f.Pause(true);
        await Create(f);
        await f.Run(f.User, "alice", 2);
        var user = await f.Read<ValkeyUser>("alice");
        Assert.Equal("TargetPaused", user.Status!.Conditions![0].Reason);
        Assert.Equal("target", user.Status.TargetUid);
        if (mode != "empty") await f.Client.DeleteAsync(await f.F.Cluster());
        if (mode == "recreated")
        {
            await f.Client.CreateAsync(new ValkeyCluster { Metadata = Meta("db"), Spec = new() });
            await f.Run(f.User, "alice");
            user = await f.Read<ValkeyUser>("alice");
            Assert.Equal("TargetUidMismatch", user.Status!.Conditions![0].Reason);
        }
        if (mode == "empty")
        {
            await f.Pause(false);
            await new ValkeyCube.Workloads.WorkloadProjector(f.Client, f.F.Target)
                .ApplyFilesAsync(ValkeyCube.Workloads.InternalCredentialBundle.Generate(), [], null, default);
        }
        await f.Client.DeleteAsync(user);
        await f.Run(f.User, "alice");
        Assert.Empty(await f.Client.ListAsync<ValkeyUser>());
        Assert.Empty(f.F.Wire.Sent);
    }

    [Fact]
    public async Task PartialSyncCannotAdvanceRevision()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await Create(f);
        f.F.Wire.Unreachable = "db-vkc-s0-1";
        await f.Run(f.User, "alice", 3);
        var status = (await f.Read<ValkeyUser>("alice")).Status!;
        Assert.Null(status.AppliedRevision);
        Assert.Equal(5, status.AppliedMembers);
        Assert.Equal(f.F.Wire.Unreachable, Assert.Single(status.FailedMembers!));
        f.F.Wire.Unreachable = null;
        await f.Run(f.User, "alice");
        status = (await f.Read<ValkeyUser>("alice")).Status!;
        Assert.NotNull(status.AppliedRevision);
        Assert.Null(status.FailedMembers);
    }
}
