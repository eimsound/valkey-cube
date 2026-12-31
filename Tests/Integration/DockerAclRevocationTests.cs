using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;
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
}
