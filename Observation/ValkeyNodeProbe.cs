using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

public sealed record ObservationOptions
{
    public int MaxConcurrentProbes { get; init; } = 8;
    public TimeSpan ProbeTimeout { get; init; } = TimeSpan.FromSeconds(5);
    public string ClusterDomain { get; init; } = WorkloadNaming.DefaultClusterDomain;
}

public enum ProbeKind { ClusterData, SentinelData, SentinelVoter }

public sealed record ProbeRequest(ValkeyEndpoint Endpoint, ProbeKind Kind, InternalCredentialBundle Credentials,
    ValkeyTlsOptions? Tls, string? PrimaryName);

public sealed record ClusterReadings(ClusterInfo Info, IReadOnlyList<ClusterNode> Nodes,
    IReadOnlyList<ClusterShard> Shards, IReadOnlyList<SlotMigration> Migrations);

public sealed record SentinelReadings(SentinelInstance Master, IReadOnlyList<SentinelInstance> Replicas,
    IReadOnlyList<SentinelInstance> Sentinels, string? QuorumReply, ValkeyEndpoint? Address);

// Raw protocol evidence is scoped to one observation. No credentials or ACL hashes enter the topology.
public sealed record NodeReadings(HelloInfo Hello, ServerInfo Server, RoleInfo Role,
    OperatorCredentialUsed Credential, string AclDigest, IReadOnlyDictionary<string, AclUserInfo?> Users,
    IReadOnlyDictionary<string, string> Config, string? NativeId = null,
    ReplicationInfo? Replication = null, MemoryInfo? Memory = null, PersistenceInfo? Persistence = null,
    TlsInfo? Tls = null, RemoteCertificateInfo? RemoteCertificate = null, ClusterReadings? Cluster = null,
    SentinelInfo? Sentinel = null, SentinelReadings? Voter = null)
{
    internal DateTimeOffset? AclObservedAt { get; init; }
    public bool? KeyspaceEmpty { get; init; }
    public CertificateIdentity? PeerIdentity { get; init; } = RemoteCertificate == null ? null :
        new(RemoteCertificate.SerialNumber, RemoteCertificate.Sha256Fingerprint);
}

public interface IValkeyNodeProbe
{
    Task<Observation<NodeReadings>> ProbeAsync(ProbeRequest request, CancellationToken ct = default);
}

public sealed class LiveValkeyNodeProbe(ObservationOptions? options = null) : IValkeyNodeProbe, IDisposable
{
    private readonly ObservationOptions settings = options ?? new();
    private readonly SemaphoreSlim capacity = new(options?.MaxConcurrentProbes ?? 8, options?.MaxConcurrentProbes ?? 8);

    public void Dispose() => capacity.Dispose();

    public Task<Observation<NodeReadings>> ProbeAsync(ProbeRequest request, CancellationToken ct = default) =>
        ProbeBudget.RunAsync(capacity, settings.ProbeTimeout, token => ReadAsync(request, token), ct);

    private static async Task<Observation<NodeReadings>> ReadAsync(ProbeRequest request, CancellationToken ct)
    {
        var connection = new ValkeyClientOptions(request.Endpoint)
        {
            Tls = request.Tls is null ? null : request.Tls with { AllowTlsResume = false }
        };
        var credentials = request.Credentials;
        var used = OperatorCredentialUsed.Primary;
        while (true)
        {
            using var client = await ValkeyClient.ConnectAsync(connection, ct);
            var password = used == OperatorCredentialUsed.Primary
                ? credentials.OperatorPrimaryPassword : credentials.OperatorSecondaryPassword!;
            HelloInfo hello;
            try { hello = await client.Hello3Async(new(InternalUsers.Operator, password), ct); }
            catch (Resp3ServerException e) when (used == OperatorCredentialUsed.Primary &&
                credentials.OperatorSecondaryPassword != null && e.Message.Split(' ')[0] is "WRONGPASS" or "NOAUTH")
            {
                used = OperatorCredentialUsed.Secondary;
                continue; // Dispose the rejected connection before retrying HELLO.
            }
            return new Observation<NodeReadings>.Known(await CollectAsync(client, request, hello, used, ct));
        }
    }

    private static async Task<NodeReadings> CollectAsync(ValkeyClient client, ProbeRequest request,
        HelloInfo hello, OperatorCredentialUsed used, CancellationToken ct)
    {
        var server = (await client.InfoAsync("server", ct)).Server;
        var role = await client.RoleAsync(ct);
        var digest = await client.AclDigestAsync(ct);
        Dictionary<string, AclUserInfo?> users = [];
        foreach (var user in await client.AclUsersAsync(ct))
            users[user] = await client.AclGetUserAsync(user, ct);

        Dictionary<string, string> config = new(StringComparer.OrdinalIgnoreCase);
        var result = new NodeReadings(hello, server, role, used, digest, users, config,
            RemoteCertificate: client.RemoteCertificate)
        { AclObservedAt = DateTimeOffset.UtcNow };
        if (request.Kind == ProbeKind.SentinelVoter)
        {
            var name = request.PrimaryName ?? throw new ArgumentException("Missing primary name");
            var info = (await client.InfoAsync("sentinel", ct)).Sentinel;
            var id = await client.SentinelMyIdAsync(ct);
            var master = await client.SentinelMasterAsync(name, ct);
            var replicas = await client.SentinelReplicasAsync(name, ct);
            var peers = await client.SentinelSentinelsAsync(name, ct);
            string? quorum;
            try { quorum = await client.SentinelCkQuorumAsync(name, ct); }
            catch (Resp3ServerException e) when (e.Message.StartsWith("NOQUORUM", StringComparison.Ordinal))
            {
                quorum = null; // Still retain this voter's view.
            }
            var address = await client.SentinelGetMasterAddrByNameAsync(name, ct);
            return result with { NativeId = id, Sentinel = info, Voter = new(master, replicas, peers, quorum, address) };
        }

        // Never retain credentials or unrelated settings from CONFIG GET *.
        foreach (var pair in await client.ConfigGetAsync("*", ct))
            if (ValkeyConfigSchema.AllowedDataDirectives.ContainsKey(pair.Key) ||
                pair.Key is "appendonly" or "appendfsync" or "save" or "tls-auto-reload-interval")
                config[pair.Key] = pair.Value;

        result = result with
        {
            Replication = (await client.InfoAsync("replication", ct)).Replication,
            Persistence = (await client.InfoAsync("persistence", ct)).Persistence,
            Memory = (await client.InfoAsync("memory", ct)).Memory,
            Tls = (await client.InfoAsync("tls", ct)).Tls
        };
        if (request.Kind == ProbeKind.SentinelData)
            return role is RoleInfo.Primary { Offset: 0 }
                ? result with { KeyspaceEmpty = (await client.InfoAsync("keyspace", ct)).KeyspaceEmpty } : result;
        return result with
        {
            NativeId = await client.ClusterMyIdAsync(ct),
            Cluster = new(await client.ClusterInfoAsync(ct), await client.ClusterNodesAsync(ct),
                await client.ClusterShardsAsync(ct), await client.ClusterGetSlotMigrationsAsync(ct))
        };
    }
}

internal static class ProbeBudget
{
    internal static async Task<Observation<NodeReadings>> RunAsync(SemaphoreSlim capacity, TimeSpan timeout,
        Func<CancellationToken, Task<Observation<NodeReadings>>> probe, CancellationToken ct)
    {
        await capacity.WaitAsync(ct);
        try
        {
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
            deadline.CancelAfter(timeout);
            return await probe(deadline.Token);
        }
        catch (Exception e)
        {
            ct.ThrowIfCancellationRequested();
            return e switch
            {
                Resp3ServerException or Resp3ProtocolException or AmbiguousCommandOutcomeException { InnerException: Resp3ProtocolException }
                    => new Observation<NodeReadings>.Unknown(e.GetType().Name),
                OperationCanceledException or TimeoutException or AmbiguousCommandOutcomeException { InnerException: OperationCanceledException }
                    => new Observation<NodeReadings>.Unreachable("Probe timed out"),
                _ => new Observation<NodeReadings>.Unreachable(e.GetType().Name)
            };
        }
        finally { capacity.Release(); }
    }
}
