using System.Text;
using ControllerRuntime.Client;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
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

    internal static async Task BindUsers(PeripheralFixture f, params string[] names)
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

    [Fact]
    public void AclWatchesIgnoreStatusButKeepDeletionAndSpecUpdates()
    {
        var users = ValkeyUserReconciler.InputChanges<ValkeyUser>();
        var user = new ValkeyUser { Metadata = Meta("alice") };
        var update = user.DeepCopy();
        update.Status = new() { AppliedMembers = 6 };
        Assert.False(users.Update(new(user, update)));
        update.Metadata.DeletionTimestamp = DateTime.UtcNow;
        Assert.True(users.Update(new(user, update)));
        var targets = ValkeyUserReconciler.InputChanges<ValkeyCluster>();
        var target = new ValkeyCluster { Metadata = Meta("db") };
        var changed = target.DeepCopy();
        changed.Status = new() { Operation = new() { Kind = "AclSync", Phase = "Preparing" } };
        Assert.False(targets.Update(new(target, changed)));
        changed.Metadata.Generation++;
        Assert.True(targets.Update(new(target, changed)));
    }

    [Fact]
    public async Task TopologyCheckpointEventsCannotBypassBackoffAsMountsCatchUpIndividually()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        var old = Encoding.UTF8.GetString((await f.F.Acl()).Data["users.acl"]);
        await BindUsers(f, "bob");
        var load = f.F.Wire.OnSend;
        f.F.Wire.OnSend = null;
        var attempts = new List<int>();
        for (int second = 0; second < 20; second++)
        {
            if (second == 2)
            {
                f.F.Wire.OnSend = load;
                f.F.StaleAcls[1] = old;
            }
            var before = await f.F.Cluster();
            await f.F.Turn();
            var after = await f.F.Cluster();
            var op = after.Status!.Operation!;
            Assert.Equal("AclSync", op.Kind);
            Assert.Equal("Succeeded", op.Phase);
            Assert.Null(op.RequestUid);
            if (before.Status!.Operation!.Id != op.Id) attempts.Add(second);
            Assert.True((await f.F.Turn()).RequeueAfter > TimeSpan.Zero);
            Assert.Equal(after.Metadata.ResourceVersion, (await f.F.Cluster()).Metadata.ResourceVersion);
            f.Clock.Advance(1);
        }
        Assert.Equal([0, 2, 6, 14], attempts);
        Assert.Equal(14, f.F.Wire.Sent.Count(x => x == "acl")); // 6 + 6 + 1 + 1
        f.Clock.Advance(4);
        f.F.Wire.OnSend = command =>
        {
            if (command == "acl") f.F.StaleAcls.Clear();
            return Task.CompletedTask;
        };
        await f.Run(f.User, "bob");
        await f.Run(f.User, "alice");
        Assert.Equal(15, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.All(await f.Client.ListAsync<ValkeyUser>(), u => Assert.NotNull(u.Status!.AppliedRevision));

        // Runtime-only drift with identical Secret, member and operation IDs.
        f.F.StaleAcls[1] = old;
        await f.Run(f.User, "alice");
        Assert.Equal(16, f.F.Wire.Sent.Count(x => x == "acl"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TopologyReloadRechecksPasswordsAfterProbing(bool internalSecret)
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f, "bob");
        var probe = new CountingProbe(f.F)
        {
            BeforeRead = async count =>
            {
                if (count != 1) return;
                var secret = internalSecret ? await f.F.Acl() : await f.Read<V1Secret>("password");
                secret.Data[internalSecret ? InternalUsers.Operator : "password"] = "changed"u8.ToArray();
                await f.Client.UpdateAsync(secret);
            }
        };
        var controller = new ValkeyClusterReconciler(f.Client, ((IKubeClient)f.Client).Scheme, probe: probe,
            timeProvider: f.Clock, transport: f.F.Wire);
        var root = await f.F.Cluster();
        await f.Run(controller, "db");
        Assert.Equal(root.Metadata.ResourceVersion, (await f.F.Cluster()).Metadata.ResourceVersion);
        Assert.DoesNotContain("acl", f.F.Wire.Sent);
        await f.F.Turn();
        await f.Run(f.User, "alice");
        Assert.Equal(6, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.NotNull((await f.Read<ValkeyUser>("alice")).Status!.AppliedRevision);
    }

    [Fact]
    public async Task RestartAndCredentialRotationBypassStaleProjectionDelay()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f, "bob");
        f.F.Wire.OnSend = null;
        await f.F.Turn();
        await f.F.Turn();
        Assert.Equal(6, f.F.Wire.Sent.Count(x => x == "acl"));
        f.F.RunIds[1] = "restarted";
        await f.F.Turn();
        Assert.Equal(12, f.F.Wire.Sent.Count(x => x == "acl"));
        var password = await f.Read<V1Secret>("password");
        password.Data["password"] = "rotated"u8.ToArray();
        await f.Client.UpdateAsync(password);
        await f.Run(f.User, "alice");
        Assert.Equal(18, f.F.Wire.Sent.Count(x => x == "acl"));
        var secret = await f.F.Acl();
        secret.Data[InternalUsers.Operator] = "new-operator-password"u8.ToArray();
        await f.Client.UpdateAsync(secret);
        await f.Run(f.User, "bob");
        await f.F.Turn();
        Assert.Equal(24, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.All(await f.Client.ListAsync<ValkeyUser>(), u => Assert.Null(u.Status!.AppliedRevision));
    }

    [Fact]
    public async Task MissingPodLeavesRecoveryCheckpointAloneButReachableDriftStillReloads()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        var old = Encoding.UTF8.GetString((await f.F.Acl()).Data["users.acl"]);
        await BindUsers(f, "bob");
        await f.Run(f.User, "alice");
        await f.Run(f.User, "bob");
        var pod = await f.Read<V1Pod>("db-vkc-s0-1");
        await f.Client.DeleteAsync(pod);
        var root = await f.F.Cluster();
        async Task Drain()
        {
            await f.Run(f.User, "alice");
            await f.Run(f.User, "bob");
            f.Clock.Advance(5);
        }
        await Drain();
        await Drain();
        Assert.Equal(root.Metadata.ResourceVersion, (await f.F.Cluster()).Metadata.ResourceVersion);
        Assert.Equal(6, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.All(await f.Client.ListAsync<ValkeyUser>(), u =>
        {
            Assert.Equal("AclSyncPending", u.Status!.Conditions![0].Reason);
            Assert.Equal(5, u.Status.AppliedMembers);
            Assert.Equal(pod.Metadata.Name, Assert.Single(u.Status.FailedMembers!));
        });

        f.F.Wire.OnSend = command =>
        {
            if (command == "acl") f.F.StaleAcls.Clear();
            return Task.CompletedTask;
        };
        f.F.StaleAcls[2] = old;
        await Drain();
        root = await f.F.Cluster();
        Assert.Equal("Failed", root.Status!.Operation!.Phase);
        await Drain();
        Assert.Equal(root.Metadata.ResourceVersion, (await f.F.Cluster()).Metadata.ResourceVersion);
        Assert.Equal(7, f.F.Wire.Sent.Count(x => x == "acl"));

        await f.F.Turn();
        await f.F.ReadyPods();
        Assert.NotEqual(pod.Metadata.Uid, (await f.Read<V1Pod>(pod.Metadata.Name)).Metadata.Uid);
        f.F.StaleAcls[1] = old;
        await Drain();
        Assert.Equal(8, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.All(await f.Client.ListAsync<ValkeyUser>(), u =>
        {
            Assert.Equal("AclApplied", u.Status!.Conditions![0].Reason);
            Assert.Equal(6, u.Status.AppliedMembers);
            Assert.Null(u.Status.FailedMembers);
        });
    }

    private const string MissingPod = "db-vkc-s0-1";

    private static async Task DisableAlice(PeripheralFixture f)
    {
        var user = await f.Read<ValkeyUser>("alice");
        user.Spec!.Enabled = false;
        await f.Client.UpdateAsync(user);
    }

    private static async Task<string> Checkpoint(PeripheralFixture f, string kind, string phase,
        string? request = null, int deadline = 60)
    {
        var root = await f.F.Cluster();
        root.Status!.Operation = new()
        {
            Id = Guid.NewGuid().ToString("N"),
            Kind = kind,
            Phase = phase,
            TargetUid = f.F.Target.Uid,
            RequestUid = request,
            DeadlineAt = f.Clock.GetUtcNow().AddSeconds(deadline).UtcDateTime,
            Attempt = 6,
            UpdatedAt = f.Clock.GetUtcNow().UtcDateTime,
            RequestGeneration = root.Metadata.Generation
        };
        await f.Client.Status().UpdateAsync(root);
        return (await f.F.Cluster()).Metadata.ResourceVersion;
    }

    private static async Task AssertMissing(PeripheralFixture f, string name = "alice")
    {
        var status = (await f.Read<ValkeyUser>(name)).Status!;
        Assert.Equal("AclSyncPending", status.Conditions![0].Reason);
        Assert.Equal(5, status.AppliedMembers);
        Assert.Equal(MissingPod, Assert.Single(status.FailedMembers!));
    }

    [Fact]
    public async Task AppliedDisableRepairsReachableDriftOnceWhilePodMissing()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f);
        await f.Run(f.User, "alice");
        var enabled = Encoding.UTF8.GetString((await f.F.Acl()).Data["users.acl"]);
        await DisableAlice(f);
        await f.Run(f.User, "alice");
        await f.Client.DeleteAsync(await f.Read<V1Pod>(MissingPod));
        f.F.StaleAcls[2] = enabled;
        f.F.Wire.OnSend = command =>
        {
            if (command == "acl") f.F.StaleAcls.Clear();
            return Task.CompletedTask;
        };
        int before = f.F.Wire.Sent.Count;
        await f.Run(f.User, "alice");
        Assert.Contains("kill alice", f.F.Wire.Sent.Skip(before));
        var root = await f.F.Cluster();
        Assert.Equal("Failed", root.Status!.Operation!.Phase);
        int sent = f.F.Wire.Sent.Count;
        for (int i = 0; i < 4; i++)
        {
            f.Clock.Advance(15);
            await f.Run(f.User, "alice");
            await AssertMissing(f);
        }
        Assert.Equal(sent, f.F.Wire.Sent.Count);
        Assert.Equal(root.Metadata.ResourceVersion, (await f.F.Cluster()).Metadata.ResourceVersion);
    }

    [Theory]
    [InlineData("Dispatched", 60, true)]
    [InlineData("Dispatched", -1, true)]
    [InlineData("Dispatched", 60, false)]
    [InlineData("Failed", -1, true)]
    [InlineData("Failed", -1, false)]
    public async Task StaleAclOperationDoesNotReplaceMissingMemberStatus(string phase, int deadline, bool legacy)
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f);
        await DisableAlice(f);
        await f.Run(f.User, "alice");
        var applied = (await f.Read<ValkeyUser>("alice")).Status!.AppliedRevision;
        Assert.NotNull(applied);
        await f.Client.DeleteAsync(await f.Read<V1Pod>(MissingPod));
        await f.Run(f.User, "alice");
        var request = legacy ? AclUserSelection.Hash($"alice:{applied}") : (await f.F.Cluster()).Status!.Operation!.RequestUid;
        var version = await Checkpoint(f, "AclSync", phase, request, deadline);
        int sent = f.F.Wire.Sent.Count;
        await f.Run(f.User, "alice", 2);
        await AssertMissing(f);
        Assert.Equal(sent, f.F.Wire.Sent.Count);
        Assert.Equal(version, (await f.F.Cluster()).Metadata.ResourceVersion);
    }

    [Theory]
    [InlineData(false, "ConfigSync")]
    [InlineData(true, "Recovery")]
    public async Task PartialDisconnectPreservesRecoveryUntilProcessesOrGrantsChange(bool deleting, string kind)
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f, "bob");
        await f.Run(f.User, "alice");
        await f.Run(f.User, "bob");
        var alice = await f.Read<ValkeyUser>("alice");
        var enabled = Encoding.UTF8.GetString((await f.F.Acl()).Data["users.acl"]);
        await f.Client.DeleteAsync(await f.Read<V1Pod>(MissingPod));
        if (deleting) await f.Client.DeleteAsync(alice);
        else await DisableAlice(f);
        int initialLoads = f.F.Wire.Sent.Count(x => x == "acl");
        await f.Run(f.User, "alice");
        Assert.Equal(5, f.F.Wire.Sent.Count(x => x == "kill alice"));
        var failed = await f.F.Cluster();
        Assert.Equal("Failed", failed.Status!.Operation!.Phase);
        f.Clock.Advance(20);
        await f.Run(f.User, "alice");
        Assert.Equal(failed.Metadata.ResourceVersion, (await f.F.Cluster()).Metadata.ResourceVersion);

        var recovery = await Checkpoint(f, kind, "Failed");
        for (int i = 0; i < 4; i++)
        {
            f.Clock.Advance(15);
            await f.Run(f.User, "bob");
            await f.Run(f.User, "alice");
            await AssertMissing(f, "bob");
            if (!deleting) await AssertMissing(f);
            var pending = await f.Read<ValkeyUser>("alice");
            Assert.Equal(alice.Status!.AppliedRevision, pending.Status!.AppliedRevision);
            Assert.NotEmpty(pending.Metadata.Finalizers);
        }
        Assert.Equal(recovery, (await f.F.Cluster()).Metadata.ResourceVersion);
        Assert.Equal(initialLoads + 5, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.Equal(5, f.F.Wire.Sent.Count(x => x == "kill alice"));

        f.F.RunIds[2] = "new-process";
        await f.Run(f.User, "alice");
        Assert.Equal(10, f.F.Wire.Sent.Count(x => x == "kill alice"));
        var bob = await f.Read<ValkeyUser>("bob");
        bob.Spec!.AclRules.Add("+ping");
        await f.Client.UpdateAsync(bob);
        await f.Run(f.User, "alice");
        Assert.Equal(15, f.F.Wire.Sent.Count(x => x == "kill alice"));
        f.F.StaleAcls[2] = enabled;
        await f.Run(f.User, "alice");
        Assert.Equal(20, f.F.Wire.Sent.Count(x => x == "kill alice"));
        f.F.StaleAcls.Clear();
        await f.F.Turn();
        await f.F.ReadyPods();
        await f.Run(f.User, "alice");
        Assert.Equal(26, f.F.Wire.Sent.Count(x => x == "kill alice"));
        if (deleting) Assert.Equal("bob", Assert.Single(await f.Client.ListAsync<ValkeyUser>()).Metadata.Name);
        else Assert.NotEqual(alice.Status!.AppliedRevision, (await f.Read<ValkeyUser>("alice")).Status!.AppliedRevision);
    }

    [Fact]
    public async Task ConcurrentDeletionsNeedIndependentDisconnectsWithoutAlternatingRetries()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f, "bob");
        await f.Run(f.User, "alice");
        await f.Run(f.User, "bob");
        await f.Client.DeleteAsync(await f.Read<V1Pod>(MissingPod));
        await f.Client.DeleteAsync(await f.Read<ValkeyUser>("alice"));
        await f.Client.DeleteAsync(await f.Read<ValkeyUser>("bob"));
        for (int i = 0; i < 3; i++)
        {
            await f.Run(f.User, "alice");
            await f.Run(f.User, "bob");
            f.Clock.Advance(15);
        }
        Assert.Equal(5, f.F.Wire.Sent.Count(x => x == "kill alice"));
        Assert.Equal(5, f.F.Wire.Sent.Count(x => x == "kill bob"));
        Assert.Equal(2, (await f.Client.ListAsync<ValkeyUser>()).Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReachableKillFailureCannotBeMistakenForAnUnavailableOnlyFailure(bool alreadyApplied)
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f);
        await f.Run(f.User, "alice");
        var enabled = Encoding.UTF8.GetString((await f.F.Acl()).Data["users.acl"]);
        await DisableAlice(f);
        if (alreadyApplied)
        {
            await f.Run(f.User, "alice");
            f.F.StaleAcls[2] = enabled;
        }
        int before = f.F.Wire.Sent.Count;
        await f.Client.DeleteAsync(await f.Read<V1Pod>(MissingPod));
        var load = f.F.Wire.OnSend!;
        f.F.Wire.OnSend = command =>
        {
            if (command == "kill alice") throw new Resp3ServerException(new Resp3Value.SimpleError("ERR rejected"));
            f.F.StaleAcls.Clear();
            return load(command);
        };
        await f.Run(f.User, "alice");
        Assert.Equal(6, (await f.Read<ValkeyUser>("alice")).Status!.FailedMembers!.Count);
        f.F.Wire.OnSend = load;
        await f.Run(f.User, "alice");
        await AssertMissing(f);
        f.Clock.Advance(30);
        await f.Run(f.User, "alice");
        Assert.Equal(10, f.F.Wire.Sent.Skip(before).Count(x => x == "kill alice"));
    }

    [Fact]
    public async Task RestartBetweenKillAndVerificationCannotAcknowledgeReplacement()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f);
        await DisableAlice(f);
        await f.Client.DeleteAsync(await f.Read<V1Pod>(MissingPod));
        var load = f.F.Wire.OnSend!;
        f.F.Wire.OnSend = async command =>
        {
            await load(command);
            if (command == "kill alice") f.F.RunIds[0] = "new-process";
        };
        await f.Run(f.User, "alice");
        f.F.Wire.OnSend = load;
        await f.Run(f.User, "alice");
        await AssertMissing(f);
        Assert.Equal(10, f.F.Wire.Sent.Count(x => x == "kill alice"));
        var version = await Checkpoint(f, "Recovery", "Dispatched");
        await f.Run(f.User, "alice");
        await AssertMissing(f);
        Assert.Equal(version, (await f.F.Cluster()).Metadata.ResourceVersion);
    }

    [Fact]
    public async Task TopologyFirstDisableStillNeedsClientKill()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f, "bob");
        await f.Run(f.User, "alice");
        await DisableAlice(f);
        await f.F.Turn();
        Assert.Null((await f.F.Cluster()).Status!.Operation!.RequestUid);
        Assert.DoesNotContain("kill alice", f.F.Wire.Sent);
        await f.Run(f.User, "bob");
        await f.Run(f.User, "alice");
        Assert.Equal(6, f.F.Wire.Sent.Count(x => x == "kill alice"));
        Assert.Equal("AclApplied", (await f.Read<ValkeyUser>("alice")).Status!.Conditions![0].Reason);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task BackwardClockJumpResetsAclRetry(bool topologyFirst)
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        await BindUsers(f);
        var load = f.F.Wire.OnSend;
        f.F.Wire.OnSend = null;
        if (topologyFirst) await f.F.Turn();
        else await f.Run(f.User, "alice");
        f.Clock.Advance(-3600);
        f.F.Wire.OnSend = load;
        await f.Run(f.User, "alice");
        Assert.Equal(12, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.NotNull((await f.Read<ValkeyUser>("alice")).Status!.AppliedRevision);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task ProjectionLagCannotPingPongBetweenTopologyAndUsers(bool topologyFirst, bool cluster)
    {
        using var f = new PeripheralFixture(cluster: cluster);
        int members = cluster ? 6 : 3;
        async Task<ValkeyOperationRecord> Operation() => cluster ? (await f.F.Cluster()).Status!.Operation! :
            (await f.F.Sentinel()).Status!.Operation!;
        await f.F.Bootstrap();
        await BindUsers(f, "bob");
        var load = f.F.Wire.OnSend;
        f.F.Wire.OnSend = null; // The API has the new file, kubelet still mounts the old one.
        if (topologyFirst) await f.F.Turn();
        else await f.Run(f.User, "alice");
        var first = await Operation();
        Assert.Equal("Succeeded", first.Phase);

        // Replay queued events from root checkpoints and sibling status patches.
        async Task Drain()
        {
            await f.Run(f.User, "alice");
            await f.F.Turn();
            await f.Run(f.User, "bob");
            await f.F.Turn();
        }
        await Drain();
        await Drain();
        Assert.Equal(members, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.Equal(first.Id, (await Operation()).Id);
        Assert.All(await f.Client.ListAsync<ValkeyUser>(), u => Assert.Null(u.Status!.AppliedRevision));

        f.Clock.Advance(2);
        f.F.Wire.OnSend = load;
        await Drain();
        await Drain();
        Assert.Equal(2 * members, f.F.Wire.Sent.Count(x => x == "acl"));
        Assert.All(await f.Client.ListAsync<ValkeyUser>(), u =>
        {
            Assert.NotNull(u.Status!.AppliedRevision);
            Assert.Equal(members, u.Status.AppliedMembers);
        });
        Assert.Equal("Ready", cluster ? (await f.F.Cluster()).Status!.Phase : (await f.F.Sentinel()).Status!.Phase);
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

        await f.Run(f.User, "alice");
        Assert.Equal(6, f.F.Wire.Sent.Count(x => x == "kill alice"));
        Assert.NotEmpty((await f.Read<ValkeyUser>("alice")).Metadata.Finalizers);
        f.Clock.Advance(2);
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

    [Theory]
    [InlineData("backup", "backup-id", null, true)]
    [InlineData("backup", null, null, false)]
    [InlineData("backup", "", null, false)]
    [InlineData("backup", "backup-id", "core", false)]
    [InlineData("data", "backup-id", null, false)]
    public async Task OnlyUnambiguousLegacyBackupPodsCanBeIgnoredDuringDeletion(
        string component, string? backupUid, string? tier, bool released)
    {
        using var f = new PeripheralFixture();
        await new WorkloadProjector(f.Client, f.F.Target)
            .ApplyFilesAsync(InternalCredentialBundle.Generate(), [], null, default);
        await Create(f);
        await f.Run(f.User, "alice", 2);
        var pod = new V1Pod { Metadata = Meta("backup-job-pod") };
        pod.Metadata.Labels = new Dictionary<string, string>
        {
            [WorkloadLabels.TargetUid] = f.F.Target.Uid,
            [WorkloadLabels.Component] = component
        };
        if (backupUid != null) pod.Metadata.Labels[WorkloadLabels.BackupUid] = backupUid;
        if (tier != null) pod.Metadata.Labels[WorkloadLabels.Tier] = tier;
        await f.Client.CreateAsync(pod);
        await f.Client.DeleteAsync(await f.Read<ValkeyUser>("alice"));
        await f.Run(f.User, "alice");
        var users = await f.Client.ListAsync<ValkeyUser>();
        if (released) Assert.Empty(users);
        else Assert.NotEmpty(Assert.Single(users).Metadata.Finalizers);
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
