using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Execution;
using ValkeyCube.Protocol;
using ValkeyCube.Tests.Controllers;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Controllers.PeripheralFixture;
using static ValkeyCube.Tests.Integration.DockerRuntime;

namespace ValkeyCube.Tests.Integration;

[Collection("Integration")]
public sealed class DockerAclRevocationTests
{
    [DockerFact]
    public async Task CompletedEventRequiresOldOperatorPasswordRejectionOnAllMembers()
    {
        await using var f = new DockerRuntime(true);
        await f.Until(async () => (await f.Cluster()).Status?.Phase == "Ready");
        var members = await f.Pods();
        Assert.Equal(6, members.Length);
        for (int cycle = 1; cycle <= 3; cycle++)
        {
            var previous = (await f.Credentials()).OperatorPrimaryPassword;
            var root = await f.Cluster();
            root.Metadata.Annotations = new Dictionary<string, string>
            {
                ["valkey-cube.io/rotate-operator-credentials"] = $"rotate-{cycle}"
            };
            await f.Client.UpdateAsync(root);
            await f.Until(async () => (await f.Client.ListAsync<Corev1Event>())
                .Count(e => e.Reason == "OperatorCredentialRotationCompleted") >= cycle);
            var events = await f.Client.ListAsync<Corev1Event>();
            Assert.Equal(cycle, events.Count(e => e.Reason == "OperatorCredentialRotationStarted"));
            Assert.Equal(cycle, events.Count(e => e.Reason == "OperatorCredentialRetirementPending"));
            Assert.Equal(cycle, events.Count(e => e.Reason == "OperatorCredentialRotationCompleted"));
            var current = (await f.Credentials()).OperatorPrimaryPassword;
            foreach (var pod in members)
            {
                using var client = await Connect(pod, current);
                var denied = await Assert.ThrowsAsync<Resp3ServerException>(() => Connect(pod, previous));
                Assert.StartsWith("WRONGPASS", denied.Message);
            }
        }
    }

    [DockerFact]
    public async Task DeletionAfterLoadDisconnectsExistingClientAndRejectsNewLoginsOnEveryMember()
    {
        await using var f = new DockerRuntime(true);
        await f.Until(async () => (await f.Cluster()).Status?.Phase == "Ready");
        const string name = "orders";
        const string password = "test-password";
        await f.Client.CreateAsync(new V1Secret
        {
            Metadata = Meta(name),
            Data = new Dictionary<string, byte[]> { ["password"] = "test-password"u8.ToArray() }
        });
        await f.Client.CreateAsync(new ValkeyUser
        {
            Metadata = Meta(name),
            Spec = new()
            {
                TargetRef = Target(),
                Username = name,
                PasswordSecretRef = new() { Name = name },
                AclRules = ["+hello", "+ping"]
            }
        });
        await f.Until(async () => (await f.Read<ValkeyUser>(name)).Status is { AppliedRevision: not null, AppliedMembers: 6 }, f.User, name);
        var pods = await f.Pods();
        using var existing = await Connect(pods[0], password, name);
        Assert.Equal("PONG", await existing.PingAsync());
        var adminPassword = (await f.Credentials()).OperatorPrimaryPassword;
        using var admin = await Connect(pods[0], adminPassword);
        Assert.True(await admin.ClientHasUserAsync(name));

        await f.Client.DeleteAsync(await f.Read<ValkeyUser>(name));
        await f.Until(async () => (await f.Client.ListAsync<ValkeyUser>()).Count == 0, f.User, name);
        await Assert.ThrowsAnyAsync<IOException>(() => existing.PingAsync());
        foreach (var pod in pods)
        {
            using var client = await Connect(pod, adminPassword);
            Assert.Null(await client.AclGetUserAsync(name));
            Assert.False(await client.ClientHasUserAsync(name));
            var error = await Assert.ThrowsAsync<Resp3ServerException>(() => Connect(pod, password, name));
            Assert.StartsWith("WRONGPASS", error.Message);
        }
    }

    [DockerFact]
    public Task ClusterMixedRevocationsShareLoadsAndDisconnectNewSessions() => MixedRevocations(true);

    [DockerFact]
    public Task SentinelMixedRevocationsShareLoadsAndDisconnectNewSessions() => MixedRevocations(false);

    private static async Task MixedRevocations(bool cluster)
    {
        var clock = new FakeTimeProvider();
        await using var f = new DockerRuntime(cluster, clock);
        await f.Until(async () => (cluster ? (await f.Cluster()).Status?.Phase : (await f.Sentinel()).Status?.Phase) == "Ready");
        var target = Target();
        if (!cluster) target.Kind = ValkeyTargetKinds.ValkeySentinel;
        string[] names = ["alice", "bob", "carol", "dan"];
        const string password = "test-password";
        await f.Client.CreateAsync(new V1Secret
        {
            Metadata = Meta("password"),
            Data = new Dictionary<string, byte[]> { ["password"] = "test-password"u8.ToArray() }
        });
        foreach (var name in names)
            await f.Client.CreateAsync(new ValkeyUser
            {
                Metadata = Meta(name),
                Spec = new()
                {
                    TargetRef = target,
                    Username = name,
                    DisconnectOnRevoke = name is "alice" or "dan",
                    PasswordSecretRef = new() { Name = "password" },
                    AclRules = ["+hello", "+ping"]
                }
            });

        async Task Drain()
        {
            foreach (var name in names) await f.User.ReconcileAsync(new("ns", name));
        }
        await Drain(); // Finalizers
        await Drain(); // Target bindings
        await Drain();
        await f.Sync();
        clock.Advance(2);
        await Drain();
        var alice = await f.Read<ValkeyUser>("alice");
        var revision = alice.Status!.AppliedRevision;
        Assert.NotNull(revision);
        var pods = (await f.Pods()).Where(p => p.Metadata.Labels[WorkloadLabels.Tier] != "sentinel").ToArray();
        Assert.Equal(cluster ? 6 : 3, pods.Length);
        var adminPassword = (await f.Credentials()).OperatorPrimaryPassword;
        async Task<int> Loads(V1Pod pod)
        {
            using var admin = await Connect(pod, adminPassword);
            var stats = (await admin.InfoAsync("commandstats")).Sections["Commandstats"]["cmdstat_acl|load"];
            return int.Parse(stats.Split(',').Single(field => field.StartsWith("calls="))["calls=".Length..]);
        }
        var before = await Task.WhenAll(pods.Select(Loads));

        alice.Spec!.Enabled = false;
        await f.Client.UpdateAsync(alice);
        foreach (var name in names[1..]) await f.Client.DeleteAsync(await f.Read<ValkeyUser>(name));
        var revoked = (await f.Client.ListAsync<ValkeyUser>()).ToArray();
        await Drain();
        Assert.Equal(4, (await f.Client.ListAsync<ValkeyUser>()).Count);
        Assert.Equal(revision, (await f.Read<ValkeyUser>("alice")).Status!.AppliedRevision);

        // The old file still admits clients after the first round of kills.
        var sessions = new List<ValkeyClient>();
        try
        {
            foreach (var name in names) sessions.Add(await Connect(pods[0], password, name));
            // Keep one projected volume behind until 86.7s. The retry
            // schedule is virtual, but each LOAD reads the real mounted file.
            foreach (var delay in new[] { 2, 4, 8 })
            {
                clock.Advance(delay);
                await Drain();
            }
            var last = pods[^1];
            await f.Sync(deferProjectionFor: last.Metadata.Name);
            foreach (var delay in new[] { 10, 20, 20, 20 })
            {
                clock.Advance(delay);
                await Drain();
            }
            clock.Advance(2.7);
            await f.Sync();
            await Drain();
            Assert.Equal(4, (await f.Client.ListAsync<ValkeyUser>()).Count);
            Assert.DoesNotContain(await f.Client.ListAsync<Corev1Event>(), e => e.Reason == AclDenialDeliveryTests.Reason &&
                e.Message.StartsWith($"member={last.Metadata.Name} ", StringComparison.Ordinal));
            using (var stale = await Connect(last, password, "alice")) Assert.Equal("PONG", await stale.PingAsync());

            clock.Advance(17.3);
            foreach (var name in names[..3]) await f.User.ReconcileAsync(new("ns", name));
            var fault = new EventFailureClient(f.Client, AclDenialDeliveryTests.Reason, lostResponse: cluster,
                e => e.Message.StartsWith($"member={last.Metadata.Name} ", StringComparison.Ordinal));
            var retry = new ValkeyUserReconciler(fault, fault.Scheme, null, f.Client,
                new(new(f.State, new LiveValkeyExecutionTransport(f.Client))), f.Probe, clock: clock);
            await retry.ReconcileAsync(new("ns", "dan"));
            Assert.Single(fault.Attempts);
            Assert.NotEmpty((await f.Read<ValkeyUser>("dan")).Metadata.Finalizers);
            await Drain();
            await Drain();
            Assert.NotEqual(revision, Assert.Single(await f.Client.ListAsync<ValkeyUser>()).Status!.AppliedRevision);
            foreach (var session in sessions) await Assert.ThrowsAnyAsync<IOException>(() => session.PingAsync());
        }
        finally { foreach (var session in sessions) session.Dispose(); }

        AclDenialDeliveryTests.AssertDelivered(await f.Client.ListAsync<Corev1Event>(), revoked,
            pods.Select(p => p.Metadata.Name).ToArray());
        var after = await Task.WhenAll(pods.Select(Loads));
        Assert.InRange(after.Sum() - before.Sum(), 1, cluster ? 42 : 19);
        for (int i = 0; i < pods.Length; i++)
        {
            Assert.Equal(before[i] + (i == pods.Length - 1 ? 9 : 5), after[i]);
            using var admin = await Connect(pods[i], adminPassword);
            foreach (var name in names)
            {
                if (name == "alice") Assert.False((await admin.AclGetUserAsync(name))!.Enabled);
                else Assert.Null(await admin.AclGetUserAsync(name));
                Assert.False(await admin.ClientHasUserAsync(name));
                var denied = await Assert.ThrowsAsync<Resp3ServerException>(() => Connect(pods[i], password, name));
                Assert.StartsWith("WRONGPASS", denied.Message);
            }
        }
    }
}
