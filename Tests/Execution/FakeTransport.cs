using ValkeyCube.Execution;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Execution;

internal sealed class FakeTransport : IValkeyExecutionTransport
{
    internal int Opened, Disposed;
    internal readonly List<string> Sent = [];
    internal string? Native, Run;
    internal long Epoch = 10;
    internal bool Loading, Tilt;
    internal bool KeyspaceEmpty = true;
    internal Func<ObservedMember, ReplicationInfo>? Replication { get; set; }
    internal RoleInfo? Role;
    internal Func<Task>? OnConnect;
    internal SlotMigration[] Migrations = [];
    internal ClusterNode[]? Nodes;
    internal Func<string, Task>? OnSend;
    internal long Killed { get; set; }
    internal AclUserInfo? Lookup { get; set; }
    internal bool LiveSession { get; set; }
    internal string? Unreachable { get; set; }

    public async Task<IValkeyExecutionSession> ConnectAsync(WorkloadTarget target, ObservedMember member,
        InternalCredentialBundle credentials, CancellationToken ct)
    {
        if (Unreachable == member.Name) throw new IOException();
        Opened++;
        if (OnConnect != null) await OnConnect();
        return new Session(this, member);
    }

    private sealed class Session(FakeTransport fake, ObservedMember member) : IValkeyExecutionSession
    {
        private bool disposed;
        private bool identified;
        private Task Send(string command)
        {
            if (disposed || !identified) throw new InvalidOperationException();
            fake.Sent.Add(command);
            return fake.OnSend?.Invoke(command) ?? Task.CompletedTask;
        }
        public void Dispose() { disposed = true; fake.Disposed++; }
        public Task<string> RunIdAsync()
        {
            identified = true;
            return Task.FromResult(fake.Run ?? member.Runtime().RunId);
        }
        public Task<string> ClusterMyIdAsync() => Task.FromResult(fake.Native ?? member.Runtime().NativeId!);
        public Task<string> SentinelMyIdAsync() => ClusterMyIdAsync();
        public Task<bool> LoadingAsync() => Task.FromResult(fake.Loading);
        public Task<bool?> TiltAsync() => Task.FromResult<bool?>(fake.Tilt);
        public Task<ReplicationInfo> ReplicationAsync() =>
            Task.FromResult(fake.Replication?.Invoke(member) ?? member.Runtime().Replication!);
        public Task<bool> KeyspaceEmptyAsync() => Task.FromResult(fake.KeyspaceEmpty);
        public Task<RoleInfo> RoleAsync() => Task.FromResult<RoleInfo>(fake.Role ?? (member.Runtime().PrimaryEndpoint is { } ep ?
            new RoleInfo.Replica(ep, "connected", 100) : new RoleInfo.Primary(100, [])));
        public Task<long> EpochAsync() => Task.FromResult(fake.Epoch);
        public Task<ClusterNode[]> ClusterNodesAsync() => Task.FromResult(fake.Nodes ??
            [new ClusterNode(member.Name, member.PodAddress!, ["myself"], Node(0,0).Name, 10, "connected",
                member.MemberId == 0 ? [new(0, 5461)] : [], [])]);
        public Task<SlotMigration[]> ClusterGetSlotMigrationsAsync() => Task.FromResult(fake.Migrations);
        public Task<ValkeyEndpoint?> SentinelGetMasterAddrByNameAsync(string name) => Task.FromResult(member.Runtime().Vote?.Master);
        public Task ClusterMeetAsync(string ip, int port) => Send($"meet {ip}:{port}");
        public Task ClusterAddSlotsRangeAsync(IReadOnlyList<SlotRange> ranges) => Send($"add {ranges[0].Start}-{ranges[0].End}");
        public Task ClusterReplicateAsync(string id) => Send("replicate " + id);
        public Task ReplicaOfAsync(ValkeyEndpoint? primary) => Send("replicaof " + primary?.Host);
        public Task ConfigSetAsync(string key, string value) => Send($"set {key} {value}");
        public Task ConfigRewriteAsync() => Send("rewrite");
        public Task SentinelSetAsync(string name, IReadOnlyList<KeyValuePair<string, string>> directives) => Send("sentinel set " + name);
        public Task SentinelFlushConfigAsync() => Send("flush");
        public Task SentinelResetAsync(string name) => Send("reset " + name);
        public Task AclLoadAsync() => Send("acl");
        public async Task<long> ClientKillUserAsync(string username)
        {
            await Send("kill " + username);
            return fake.Killed;
        }
        public async Task<AclUserInfo?> AclGetUserAsync(string username)
        {
            await Send("getuser " + username);
            return fake.Lookup;
        }
        public async Task<bool> ClientHasUserAsync(string username)
        {
            await Send("clients " + username);
            return fake.LiveSession;
        }
        public Task ClusterFailoverAsync() => Send("failover");
        public Task SentinelFailoverCoordinatedAsync(string name) => Send("coordinated " + name);
        public Task ClusterCancelSlotMigrationsAsync() => Send("cancel");
        public Task ClusterMigrateSlotsAsync(IReadOnlyList<SlotRange> ranges, string id) => Send("migrate " + id);
        public Task ClusterForgetAsync(string id) => Send("forget " + id);
    }
}
