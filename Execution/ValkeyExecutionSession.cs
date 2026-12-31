using System.Text;
using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Meta;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Execution;

public interface IValkeyExecutionTransport
{
    Task<IValkeyExecutionSession> ConnectAsync(WorkloadTarget target, ObservedMember member,
        InternalCredentialBundle credentials, CancellationToken ct);
}

/// <summary>One authenticated connection scoped to the lifetime and cancellation token of a step.</summary>
public interface IValkeyExecutionSession : IDisposable
{
    Task<string> RunIdAsync();
    Task<string> ClusterMyIdAsync();
    Task<string> SentinelMyIdAsync();
    Task<bool> LoadingAsync();
    Task<bool?> TiltAsync();
    Task<RoleInfo> RoleAsync();
    Task<ReplicationInfo> ReplicationAsync();
    Task<bool> KeyspaceEmptyAsync();
    Task<long> EpochAsync();
    Task<ClusterNode[]> ClusterNodesAsync();
    Task<SlotMigration[]> ClusterGetSlotMigrationsAsync();
    Task<ValkeyEndpoint?> SentinelGetMasterAddrByNameAsync(string name);
    Task ClusterMeetAsync(string ip, int port);
    Task ClusterAddSlotsRangeAsync(IReadOnlyList<SlotRange> ranges);
    Task ClusterReplicateAsync(string id);
    Task ReplicaOfAsync(ValkeyEndpoint? primary);
    Task ConfigSetAsync(string key, string value);
    Task ConfigRewriteAsync();
    Task SentinelSetAsync(string name, IReadOnlyList<KeyValuePair<string, string>> directives);
    Task SentinelFlushConfigAsync();
    Task SentinelResetAsync(string name);
    Task AclLoadAsync();
    Task<long> ClientKillUserAsync(string username);
    Task<AclUserInfo?> AclGetUserAsync(string username);
    Task<bool> ClientHasUserAsync(string username);
    Task ClusterFailoverAsync();
    Task SentinelFailoverCoordinatedAsync(string name);
    Task ClusterCancelSlotMigrationsAsync();
    Task ClusterMigrateSlotsAsync(IReadOnlyList<SlotRange> ranges, string id);
    Task ClusterForgetAsync(string id);
}

internal sealed class ExecutionPreflightException(string message, Exception? cause = null) : IOException(message, cause);

public sealed class LiveValkeyExecutionTransport(IReader reader,
    string clusterDomain = WorkloadNaming.DefaultClusterDomain) : IValkeyExecutionTransport
{
    public async Task<IValkeyExecutionSession> ConnectAsync(WorkloadTarget target, ObservedMember member,
        InternalCredentialBundle credentials, CancellationToken ct)
    {
        var voter = member.Tier == MemberTier.Sentinel;
        var ip = member.PodIp ?? throw new InvalidOperationException("Missing numeric member address");
        ValkeyTlsPem? pem = null;
        if (target.Tls.Enabled)
        {
            try
            {
                var secret = await reader.GetAsync<V1Secret>(new(target.Namespace, target.TlsSecret), ct);
                string Read(string key) => secret.Data?.TryGetValue(key, out var value) == true && value is { Length: > 0 }
                    ? Encoding.UTF8.GetString(value)
                    : throw new ExecutionPreflightException($"TLS Secret {target.TlsSecret} lacks {key}");
                pem = new(Read("ca.crt"), Read("tls.crt"), target.Tls.RequireClientAuth ? Read("tls.key") : null);
            }
            catch (Exception e) when (KubeErrorHelper.IsNotFound(e) || e is System.Security.Cryptography.CryptographicException)
            {
                throw new ExecutionPreflightException($"Missing or invalid TLS Secret {target.TlsSecret}", e);
            }
        }
        try
        {
            var host = WorkloadNaming.PodFqdn(member.Name, voter ? target.Names.SentinelPeers : target.Names.Peers,
                target.Namespace, clusterDomain);
            var options = new ValkeyClientOptions(new(ip.ToString(), voter ? ValkeyConfigRenderer.SentinelPort : ValkeyConfigRenderer.DataPort))
            {
                Tls = pem?.Options(host)
            };
            async Task<Session> Open(string password)
            {
                var client = await ValkeyClient.ConnectAsync(options, ct);
                try
                {
                    var auth = new ValkeyCredentials(InternalUsers.Operator, password);
                    await client.Hello3Async(auth, ct);
                    return new(client, auth, pem, ct);
                }
                catch { client.Dispose(); throw; }
            }

            try { return await Open(credentials.OperatorPrimaryPassword); }
            catch (Resp3ServerException e) when (credentials.OperatorSecondaryPassword != null &&
                e.Message.Split(' ')[0] is "WRONGPASS" or "NOAUTH")
            {
                return await Open(credentials.OperatorSecondaryPassword);
            }
        }
        catch (System.Security.Authentication.AuthenticationException e)
        {
            pem?.Dispose();
            throw new ExecutionPreflightException("TLS authentication failed", e);
        }
        catch { pem?.Dispose(); throw; }
    }

    private sealed class Session(ValkeyClient client, ValkeyCredentials auth, ValkeyTlsPem? pem, CancellationToken ct)
        : IValkeyExecutionSession
    {
        public void Dispose() { client.Dispose(); pem?.Dispose(); }
        public async Task<string> RunIdAsync() => (await client.InfoAsync("server", ct)).Server.RunId;
        public Task<string> ClusterMyIdAsync() => client.ClusterMyIdAsync(ct);
        public Task<string> SentinelMyIdAsync() => client.SentinelMyIdAsync(ct);
        public async Task<bool> LoadingAsync() => (await client.InfoAsync("persistence", ct)).Persistence.Loading;
        public async Task<bool?> TiltAsync() => (await client.InfoAsync("sentinel", ct)).Sentinel?.Tilt;
        public async Task<ReplicationInfo> ReplicationAsync() => (await client.InfoAsync("replication", ct)).Replication;
        public async Task<bool> KeyspaceEmptyAsync() => (await client.InfoAsync("keyspace", ct)).KeyspaceEmpty;
        public Task<RoleInfo> RoleAsync() => client.RoleAsync(ct);
        public async Task<long> EpochAsync() => (await client.ClusterInfoAsync(ct)).CurrentEpoch;
        public Task<ClusterNode[]> ClusterNodesAsync() => client.ClusterNodesAsync(ct);
        public Task<SlotMigration[]> ClusterGetSlotMigrationsAsync() => client.ClusterGetSlotMigrationsAsync(ct);
        public Task<ValkeyEndpoint?> SentinelGetMasterAddrByNameAsync(string name) => client.SentinelGetMasterAddrByNameAsync(name, ct);
        public Task ClusterMeetAsync(string ip, int port) => client.ClusterMeetAsync(ip, port, ct);
        public Task ClusterAddSlotsRangeAsync(IReadOnlyList<SlotRange> ranges) => client.ClusterAddSlotsRangeAsync(ranges, ct);
        public Task ClusterReplicateAsync(string id) => client.ClusterReplicateAsync(id, ct);
        public Task ReplicaOfAsync(ValkeyEndpoint? primary) => client.ReplicaOfAsync(primary, ct);
        public Task ConfigSetAsync(string key, string value) => client.ConfigSetAsync(key, value, ct);
        public Task ConfigRewriteAsync() => client.ConfigRewriteAsync(ct);
        public Task SentinelSetAsync(string name, IReadOnlyList<KeyValuePair<string, string>> directives) => client.SentinelSetAsync(name, directives, ct);
        public Task SentinelFlushConfigAsync() => client.SentinelFlushConfigAsync(ct);
        public Task SentinelResetAsync(string name) => client.SentinelResetAsync(name, ct);
        public Task AclLoadAsync() => client.AclLoadAsync(ct);
        public Task<long> ClientKillUserAsync(string username) => client.ClientKillUserAsync(username, ct);
        public Task<AclUserInfo?> AclGetUserAsync(string username) => client.AclGetUserAsync(username, ct);
        public Task<bool> ClientHasUserAsync(string username) => client.ClientHasUserAsync(username, ct);
        public Task ClusterFailoverAsync() => client.ClusterFailoverAsync(ct);
        public Task SentinelFailoverCoordinatedAsync(string name) => client.SentinelFailoverCoordinatedAsync(name, ct);
        public Task ClusterCancelSlotMigrationsAsync() => client.ClusterCancelSlotMigrationsAsync(ct);
        public Task ClusterMigrateSlotsAsync(IReadOnlyList<SlotRange> ranges, string id) => client.ClusterMigrateSlotsAsync(ranges, id, auth, ct);
        public Task ClusterForgetAsync(string id) => client.ClusterForgetAsync(id, ct);
    }
}
