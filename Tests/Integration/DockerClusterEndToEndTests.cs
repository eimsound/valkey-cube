using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Protocol;
using ValkeyCube.Storage.Tests;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Controllers.PeripheralFixture;
using static ValkeyCube.Tests.Integration.DockerRuntime;

namespace ValkeyCube.Tests.Integration;

[Collection("Integration")]
public sealed class DockerClusterEndToEndTests
{
    [DockerFact]
    public async Task AuthorizedColdRestartWithSixOriginalClaims()
    {
        await using var f = new DockerRuntime(true);
        var root = await f.Cluster();
        // Give all six isolated Pods time to start before Valkey can promote a replica.
        (root.Spec!.Config ??= new())["cluster-node-timeout"] = "60000";
        await f.Client.UpdateAsync(root);
        await f.Until(async () => (await f.Cluster()).Status is { Phase: "Ready", ColdBaseline.Nodes.Count: 6 });
        var before = await CheckCluster(f, 3);
        var originalIps = (await f.Pods()).Select(p => p.Status.PodIP).ToHashSet();
        var password = (await f.Credentials()).OperatorPrimaryPassword;
        await ApplyUser(f, "app-writer", ["+set", "+get", "+mset", "+mget", "+ping", "+hello", "~app:*", "~{app:s?}:k"]);
        await CheckData(before);
        await Task.Delay(2000);
        await f.StopAllAndChangeNetwork();
        await f.Until(async () => (await f.Cluster()).Status?.ColdRestart?.Challenge != null);
        Assert.Empty(await f.Pods());
        root = await f.Cluster();
        var state = root.Status!.ColdRestart!;
        (root.Metadata.Annotations ??= new Dictionary<string, string>())["valkey-cube.io/cold-restart-cluster"] =
            $"{root.Metadata.Uid}/{state.Fingerprint}/{state.Challenge}/{state.ExpiresAt:O}";
        await f.Client.UpdateAsync(root);
        // Even after MEET succeeds, gossip can take several node timeouts to update every peer's view.
        await f.Until(async () =>
        {
            var status = (await f.Cluster()).Status!;
            Assert.True(status.ColdRestart?.Failure == null, status.ColdRestart?.Failure + " MEET " + status.ColdRestart?.MeetSource + " to " + status.ColdRestart?.MeetTarget);
            if (status.Operation?.Kind == "ColdRestart" && status.Operation.Phase != "Succeeded")
                Assert.All(await f.Pods(), pod => Assert.Equal("false", pod.Metadata.Labels[WorkloadLabels.Serving]));
            return status.Phase == "Ready";
        }, seconds: 240);
        var after = await CheckCluster(f, 3);
        Assert.Empty(originalIps.Intersect((await f.Pods()).Select(p => p.Status.PodIP)));
        await CheckData(after, password);
    }

    [DockerFact]
    public async Task ReplicasToS3ToFourShards()
    {
        await using var s3 = new S3Stub { ExpectedSessionToken = null };
        await using var f = new DockerRuntime(true);
        await f.Until(async () => (await f.Cluster()).Status?.Phase == "Ready");
        var owners = await CheckCluster(f, 3);
        await ApplyUser(f, "app-writer", ["+set", "+get", "+mset", "+mget", "+ping", "+hello", "~app:*", "~{app:s?}:k"]);
        await ApplyUser(f, "temp-user", ["+ping", "+hello"]);
        await CheckData(owners);
        var pod = owners.Values.First();
        using (var temporary = await Connect(pod, "test-password", "temp-user"))
        {
            Assert.Equal("PONG", await temporary.PingAsync());
            var user = await f.Read<ValkeyUser>("temp-user");
            user.Spec!.Enabled = false;
            await f.Client.UpdateAsync(user);
            await WaitUser(f, "temp-user", user.Status!.AppliedRevision);
            await Assert.ThrowsAnyAsync<IOException>(() => temporary.PingAsync());
        }
        await Rotate(f);
        var backup = await Backup(f, s3);
        await f.Stop();
        await Restore(f, backup);
        var restored = await CheckCluster(f, 4);
        Assert.Equal("3", restored[15447].Metadata.Labels[WorkloadLabels.ShardId]);
        await CheckData(restored, (await f.Credentials()).OperatorPrimaryPassword);
    }

    private static async Task<Dictionary<int, V1Pod>> CheckCluster(DockerRuntime f, int count)
    {
        Assert.Equal(count, (await f.Cluster()).Status!.ReadyShards);
        var password = (await f.Credentials()).OperatorPrimaryPassword;
        Dictionary<int, V1Pod> owners = [];
        var pods = await f.Pods();
        Assert.Equal(count * 2, pods.Length);
        foreach (var pod in pods)
        {
            using var client = await Connect(pod, password);
            var info = await client.ClusterInfoAsync();
            Assert.Equal("ok", info.State);
            Assert.Equal(16384, info.SlotsAssigned);
            bool primary = await client.RoleAsync() is RoleInfo.Primary;
            Assert.Equal(primary ? "primary" : "replica", pod.Metadata.Labels[WorkloadLabels.Role]);
            if (!primary) continue;
            var self = Assert.Single(await client.ClusterNodesAsync(), n => n.Flags.Contains("myself"));
            Assert.NotEmpty(self.Slots);
            foreach (var range in self.Slots)
                for (int slot = range.Start; slot <= range.End; slot++) owners.Add(slot, pod);
        }
        Assert.Equal(16384, owners.Count);
        Assert.Equal(count, owners.Values.Distinct().Count());
        if (count == 4) Assert.All(owners.Values.GroupBy(p => p.Metadata.Name), group => Assert.Equal(4096, group.Count()));
        return owners;
    }

    private static async Task ApplyUser(DockerRuntime f, string name, List<string> rules)
    {
        await f.Client.CreateAsync(new V1Secret { Metadata = Meta(name), Data = new Dictionary<string, byte[]> { ["password"] = "test-password"u8.ToArray() } });
        await f.Client.CreateAsync(new ValkeyUser
        {
            Metadata = Meta(name),
            Spec = new()
            {
                TargetRef = Target(),
                Username = name,
                PasswordSecretRef = new() { Name = name },
                DisconnectOnRevoke = true,
                AclRules = rules
            }
        });
        await WaitUser(f, name, null);
    }

    private static Task WaitUser(DockerRuntime f, string name, string? previous) => f.Until(async () =>
    {
        var status = (await f.Read<ValkeyUser>(name)).Status;
        return status?.AppliedRevision != null && status.AppliedRevision != previous && status.AppliedMembers == 6 &&
            status.Conditions!.Any(c => c.Type == "Ready" && c.Status == "True");
    }, f.User, name);

    private static async Task CheckData(Dictionary<int, V1Pod> owners, string? restoredPassword = null)
    {
        // CRC16 of the hash tags. s0 and s1 share a shard, so include s3 for the middle shard.
        int[] slots = [11382, 15447, 3124, 7189];
        if (restoredPassword == null) Assert.Equal(3, slots.Select(s => owners[s]).Distinct().Count());
        for (int i = 0; i < slots.Length; i++)
        {
            var key = $"{{app:s{i}}}:k";
            using var client = restoredPassword == null ? await Connect(owners[slots[i]], "test-password", "app-writer")
                : await Connect(owners[slots[i]], restoredPassword);
            if (restoredPassword == null)
            {
                Assert.Equal(new Resp3Value.SimpleString("OK"), await client.ExecuteAsync(["SET", key, "value-" + i]));
                Assert.StartsWith("NOPERM", (await Assert.ThrowsAsync<Resp3ServerException>(() => client.ExecuteAsync(["GET", "other:key"]))).Message);
                Assert.StartsWith("NOPERM", (await Assert.ThrowsAsync<Resp3ServerException>(() => client.ConfigGetAsync("*"))).Message);
            }
            Assert.Equal("value-" + i, await Get(client, key));
        }
    }

    private static async Task Rotate(DockerRuntime f)
    {
        var old = (await f.Credentials()).OperatorPrimaryPassword;
        var root = await f.Cluster();
        root.Spec!.Config = new() { ["timeout"] = "180" };
        root.Metadata.Annotations = new Dictionary<string, string> { ["valkey-cube.io/rotate-operator-credentials"] = "rot-e2e-1" };
        await f.Client.UpdateAsync(root);
        bool overlap = false;
        await f.Until(async () =>
        {
            var credentials = await f.Credentials();
            if (credentials.OperatorSecondaryPassword != null)
            {
                Assert.Equal(old, credentials.OperatorSecondaryPassword);
                var observed = await new ClusterObserver(f.Client, f.Probe).ObserveAsync(await f.Cluster());
                if (observed.Shards.SelectMany(s => s.Members).Count(m => m.Live?.OperatorCredentialUsed == OperatorCredentialUsed.Primary) == 6)
                {
                    foreach (var pod in await f.Pods()) using (await Connect(pod, old)) { }
                    overlap = true;
                }
            }
            return credentials.OperatorSecondaryPassword == null && (await f.Cluster()).Status!.Phase == "Ready";
        });
        Assert.True(overlap);
        var events = await f.Client.ListAsync<Corev1Event>();
        Assert.Single(events, e => e.Reason == "OperatorCredentialRotationStarted");
        Assert.Single(events, e => e.Reason == "OperatorCredentialRotationCompleted");
        var password = (await f.Credentials()).OperatorPrimaryPassword;
        Assert.NotEqual(old, password);
        foreach (var pod in await f.Pods())
        {
            using var client = await Connect(pod, password);
            Assert.Equal("180", (await client.ConfigGetAsync("timeout"))["timeout"]);
            Assert.Single((await client.AclGetUserAsync(InternalUsers.Operator))!.PasswordHashes);
            await Assert.ThrowsAsync<Resp3ServerException>(() => Connect(pod, old));
        }
    }

    private static async Task<ValkeyBackup> Backup(DockerRuntime f, S3Stub s3)
    {
        await f.Client.CreateAsync(new V1Secret
        {
            Metadata = Meta("s3"),
            Data = new Dictionary<string, byte[]>
            {
                [ValkeyToolContract.S3AccessKeyIdSecretKey] = "access"u8.ToArray(),
                [ValkeyToolContract.S3SecretAccessKeySecretKey] = "secret"u8.ToArray()
            }
        });
        var parent = new ValkeyScheduledBackup
        {
            Metadata = Meta("daily"),
            Spec = new()
            {
                TargetRef = Target(),
                Schedule = "* * * * *",
                Template = new()
                {
                    Destination = new()
                    {
                        S3 = new()
                        {
                            Bucket = "store",
                            Prefix = "daily",
                            Endpoint = s3.Endpoint,
                            ForcePathStyle = true,
                            CredentialsSecretName = "s3"
                        }
                    }
                }
            }
        };
        await f.Client.CreateAsync(parent);
        parent.Status = new() { LastScheduledTime = f.ScheduleClock.GetUtcNow().UtcDateTime };
        await f.Client.Status().UpdateAsync(parent);
        f.ScheduleClock.Advance(60);
        await f.Until(async () => (await f.Client.ListAsync<ValkeyBackup>()).Count > 0, f.Schedule, "daily");
        var child = Assert.Single(await f.Client.ListAsync<ValkeyBackup>());
        Assert.Equal("Rdb", child.Spec!.Method);
        Assert.False(child.Spec.AllowPrimaryFallback);
        string name = child.Metadata.Name;
        await f.Until(async () => (await f.Client.ListAsync<V1Job>()).Count > 0, f.Backup, name);
        Assert.Equal("BackupBarrier", (await f.Cluster()).Status!.Operation!.Kind);
        await f.ExecuteJob(Assert.Single(await f.Client.ListAsync<V1Job>()));
        await f.Until(async () => (await f.Read<ValkeyBackup>(name)).Status?.Phase is "Succeeded" or "Failed", f.Backup, name);
        child = await f.Read<ValkeyBackup>(name);
        Assert.Equal("Succeeded", child.Status!.Phase);
        Assert.Equal("VALKEY081", child.Status.RdbFormat);
        Assert.Equal(3, child.Status.ShardCount);
        Assert.NotNull(child.Status.ManifestSha256);
        Assert.Equal(4, s3.Objects.Count);
        Assert.Equal("Succeeded", (await f.Cluster()).Status!.Operation!.Phase);
        return child;
    }

    private static async Task Restore(DockerRuntime f, ValkeyBackup backup)
    {
        f.Target = "newdb";
        await f.Client.CreateAsync(new ValkeyCluster
        {
            Metadata = Meta(f.Target),
            Spec = new()
            {
                Shards = 4,
                Tls = new() { Enabled = false },
                Placement = new() { StrictZoneQuorum = false },
                Bootstrap = new() { RestoreName = "cold" }
            }
        });
        var restore = new ValkeyRestore
        {
            Metadata = Meta("cold"),
            Spec = new() { TargetRef = new() { Name = f.Target }, BackupName = backup.Metadata.Name }
        };
        await f.Client.CreateAsync(restore);
        await f.Until(async () => (await f.Cluster()).Status?.Conditions?.Any(c => c.Reason == "AwaitingBootstrapRestore") == true);
        Assert.Empty(await f.Pods());
        await f.Until(async () =>
        {
            var status = (await f.Read<ValkeyRestore>("cold")).Status;
            Assert.NotEqual("Failed", status?.Phase);
            return status?.Phase == "Succeeded";
        }, f.Restore, "cold");
        Assert.Equal(3, f.Restored);
        Assert.Equal(backup.Status!.ManifestSha256, (await f.Read<ValkeyRestore>("cold")).Status!.VerifiedManifestSha256);
        Assert.Equal(restore.Metadata.Uid, (await f.Cluster()).Status!.CompletedRestoreUid);
        var destination = await f.Cluster();
        Assert.Equal("Restore", destination.Status!.Operation!.Kind);
        Assert.Equal("Succeeded", destination.Status.Operation.Phase);
        bool migrating = false;
        await f.Until(async () =>
        {
            var status = (await f.Cluster()).Status!;
            migrating |= status.Operation?.Kind == "ShardScaleOut" &&
                f.State.TryGetDispatchedStep(destination.Metadata.Uid, status.Operation) is ClusterMigrateSlotsStep;
            return status.Phase == "Ready";
        }, seconds: 80);
        Assert.True(migrating);
    }
}
