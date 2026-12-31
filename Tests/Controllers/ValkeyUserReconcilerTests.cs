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

    private static async Task BindUsers(PeripheralFixture f, params string[] names)
    {
        await Create(f);
        var template = (await f.Read<ValkeyUser>("alice")).Spec!;
        foreach (var name in names)
        {
            var spec = template.DeepCopy();
            spec.Username = name;
            spec.AclRules = ["-@Admin", "~app:*", "-@dangerous", "+@write"];
            await f.Client.CreateAsync(new ValkeyUser { Metadata = Meta(name), Spec = spec });
            await f.Run(f.User, name, 2);
        }
        await f.Run(f.User, "alice", 2);
    }

    private sealed class CountingProbe(TopologyFixture fixture) : IValkeyNodeProbe
    {
        internal int Calls;
        internal Func<int, Task>? BeforeRead;

        public async Task<Observation<NodeReadings>> ProbeAsync(ProbeRequest request, CancellationToken ct = default)
        {
            int count = Interlocked.Increment(ref Calls);
            if (BeforeRead != null) await BeforeRead(count);
            return await fixture.ProbeAsync(request, ct);
        }
    }

    [Theory]
    [InlineData(true, 6)]
    [InlineData(false, 3)]
    public async Task ConcurrentWinnersShareOneDispatchAndFreshVerification(bool cluster, int members)
    {
        CountingProbe counter = null!;
        using var f = new PeripheralFixture(cluster: cluster, probe: fixture => counter = new(fixture));
        await f.F.Bootstrap();
        await BindUsers(f, "bob", "carol", "dan");
        var load = f.F.Wire.OnSend!;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        f.F.Wire.OnSend = async command =>
        {
            entered.TrySetResult();
            await release.Task;
            await load(command);
        };

        var first = f.Run(f.User, "alice");
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var others = new[] { "bob", "carol", "dan" }.Select(n => f.Run(f.User, n)).ToArray();
        Assert.All(others, task => Assert.False(task.IsCompleted));
        release.SetResult();
        await Task.WhenAll([first, .. others]);

        Assert.Equal(12, counter.Calls); // Two passes, including Sentinel voters.
        Assert.Equal(members, f.F.Wire.Sent.Count(x => x == "acl"));
        var users = await f.Client.ListAsync<ValkeyUser>();
        Assert.Equal(4, users.Select(u => u.Status!.AppliedRevision).Distinct().Count());
        Assert.All(users, u =>
        {
            Assert.NotNull(u.Status!.AppliedRevision);
            Assert.Equal(members, u.Status.AppliedMembers);
            Assert.Equal("AclApplied", u.Status.Conditions![0].Reason);
        });
    }

    [Fact]
    public async Task QueuedWinnersShareReloadDuringProjectionLagAndAfterRotation()
    {
        CountingProbe counter = null!;
        using var f = new PeripheralFixture(probe: fixture => counter = new(fixture));
        await f.F.Bootstrap();
        await BindUsers(f, "bob", "carol");
        var load = f.F.Wire.OnSend;
        f.F.Wire.OnSend = null; // Acknowledged LOADs still see the old mounted file.
        foreach (string name in new[] { "alice", "bob", "carol" })
        {
            await f.Run(f.User, name);
            var status = (await f.Read<ValkeyUser>(name)).Status!;
            Assert.Null(status.AppliedRevision);
            Assert.Equal("VerifyingAcl", status.Conditions![0].Reason);
        }
        Assert.Equal(6, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.Equal(12, counter.Calls);
        var first = (await f.F.Cluster()).Status!.Operation!;
        Assert.Equal(64, first.RequestUid!.Length);

        f.F.Wire.OnSend = load;
        f.Clock.Advance(2);
        foreach (string name in new[] { "bob", "alice", "carol" }) await f.Run(f.User, name);
        Assert.Equal(12, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.Equal(first.RequestUid, (await f.F.Cluster()).Status!.Operation!.RequestUid);
        var revisions = (await f.Client.ListAsync<ValkeyUser>()).ToDictionary(u => u.Metadata.Name, u => u.Status!.AppliedRevision);
        Assert.All(revisions.Values, Assert.NotNull);

        var password = await f.Read<V1Secret>("password");
        password.Data["password"] = "rotated"u8.ToArray();
        await f.Client.UpdateAsync(password);
        foreach (var (name, previous) in revisions)
        {
            await f.Run(f.User, name);
            var user = await f.Read<ValkeyUser>(name);
            Assert.NotEqual(previous, user.Status!.AppliedRevision);
            Assert.Equal("AclApplied", user.Status.Conditions![0].Reason);
        }
        Assert.NotEqual(first.RequestUid, (await f.F.Cluster()).Status!.Operation!.RequestUid);
        Assert.Equal(18, f.F.Wire.Sent.Count(x => x == "acl"));
    }

    [Theory]
    [InlineData(1, 0)]
    [InlineData(7, 6)]
    public async Task PasswordChangeDuringProbeInvalidatesObservation(int changeAt, int loads)
    {
        CountingProbe counter = null!;
        using var f = new PeripheralFixture(probe: fixture => counter = new(fixture));
        await f.F.Bootstrap();
        await BindUsers(f, "bob");
        counter.BeforeRead = async count =>
        {
            if (count != changeAt) return;
            var password = await f.Read<V1Secret>("password");
            password.Data["password"] = "new"u8.ToArray();
            await f.Client.UpdateAsync(password);
        };
        await f.Run(f.User, "alice");
        Assert.Null((await f.Read<ValkeyUser>("alice")).Status!.AppliedRevision);
        Assert.Equal(loads, f.F.Wire.Sent.Count(x => x == "acl"));
        await f.Run(f.User, "bob");
        await f.Run(f.User, "alice");
        Assert.Equal(loads + 6, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.All(await f.Client.ListAsync<ValkeyUser>(), u => Assert.NotNull(u.Status!.AppliedRevision));
    }

    [Fact]
    public async Task SiblingResumesAmbiguousDispatchAndDisconnectsOncePerMember()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f, "bob");
        var bob = await f.Read<ValkeyUser>("bob");
        bob.Spec!.Enabled = false;
        await f.Client.UpdateAsync(bob);
        var load = f.F.Wire.OnSend;
        f.F.Wire.OnSend = _ => throw new IOException("lost reply");
        await f.Run(f.User, "alice");
        var dispatched = (await f.F.Cluster()).Status!.Operation!;
        Assert.Equal("Dispatched", dispatched.Phase);
        Assert.Null((await f.Read<ValkeyUser>("alice")).Status!.AppliedRevision);
        f.F.Wire.OnSend = load;
        await f.Run(f.User, "bob");
        await f.Run(f.User, "alice");
        var completed = (await f.F.Cluster()).Status!.Operation!;
        Assert.Equal(dispatched.RequestUid, completed.RequestUid);
        Assert.Equal("Succeeded", completed.Phase);
        Assert.Equal(7, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.Equal(6, f.F.Wire.Sent.Count(x => x == "kill bob"));
        Assert.All(await f.Client.ListAsync<ValkeyUser>(), u => Assert.NotNull(u.Status!.AppliedRevision));
    }

    [Fact]
    public async Task MatchingPermissionsAloneCannotProvePendingDisconnect()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f, "bob");
        var bob = await f.Read<ValkeyUser>("bob");
        bob.Spec!.Enabled = false;
        bob.Spec.DisconnectOnRevoke = false;
        await f.Client.UpdateAsync(bob);
        await f.Run(f.User, "alice");
        await f.Run(f.User, "bob");
        Assert.DoesNotContain("kill bob", f.F.Wire.Sent);

        // The new policy changes no bytes in users.acl.
        bob = await f.Read<ValkeyUser>("bob");
        bob.Spec!.DisconnectOnRevoke = true;
        await f.Client.UpdateAsync(bob);
        await f.Run(f.User, "alice");
        Assert.Equal(6, f.F.Wire.Sent.Count(x => x == "kill bob"));
        await f.Run(f.User, "bob");
        Assert.Equal(6, f.F.Wire.Sent.Count(x => x == "kill bob"));
        Assert.NotEqual(bob.Status!.AppliedRevision, (await f.Read<ValkeyUser>("bob")).Status!.AppliedRevision);
    }

    [Fact]
    public async Task DeletionDoesNotReuseSiblingDispatchOrReleaseBeforeVerification()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f, "bob");
        await f.Run(f.User, "alice");
        await f.Run(f.User, "bob");
        await f.Client.DeleteAsync(await f.Read<ValkeyUser>("alice"));

        var load = f.F.Wire.OnSend;
        f.F.Wire.OnSend = null;
        await f.Run(f.User, "bob");
        Assert.Equal("VerifyingAcl", (await f.Read<ValkeyUser>("bob")).Status!.Conditions![0].Reason);
        Assert.DoesNotContain("kill alice", f.F.Wire.Sent);
        await f.Run(f.User, "alice");
        Assert.Equal(6, f.F.Wire.Sent.Count(x => x == "kill alice"));
        Assert.NotEmpty((await f.Read<ValkeyUser>("alice")).Metadata.Finalizers);

        f.F.Wire.OnSend = load;
        await f.Run(f.User, "alice");
        Assert.Equal(12, f.F.Wire.Sent.Count(x => x == "kill alice"));
        Assert.Equal("bob", Assert.Single(await f.Client.ListAsync<ValkeyUser>()).Metadata.Name);
    }

    [Fact]
    public async Task PasswordRotationCannotTakeOverDifferentAmbiguousDispatch()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f, "bob");
        f.F.Wire.OnSend = _ => throw new IOException("lost reply");
        await f.Run(f.User, "alice");
        var dispatched = (await f.F.Cluster()).Status!.Operation!;
        var password = await f.Read<V1Secret>("password");
        password.Data["password"] = "new"u8.ToArray();
        await f.Client.UpdateAsync(password);
        await f.Run(f.User, "bob");
        Assert.Equal(dispatched.Id, (await f.F.Cluster()).Status!.Operation!.Id);
        Assert.Single(f.F.Wire.Sent, x => x == "acl");
        Assert.All(await f.Client.ListAsync<ValkeyUser>(), user =>
        {
            Assert.Null(user.Status!.AppliedRevision);
            Assert.Equal("AclSyncPending", user.Status.Conditions![0].Reason);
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
