using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using ControllerRuntime.Client;
using k8s;
using k8s.Models;
using KubeMachinery.Schema;
using KubeMachinery.Serialization;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Tests.Observation;

internal sealed class ObservationFixture : IValkeyNodeProbe
{
    private static V1ObjectMeta Metadata(string name) => new() { Name = name, NamespaceProperty = "ns", Uid = name + "-uid" };
    internal ValkeyCluster Cluster { get; } = new() { Metadata = Metadata("cache"), Spec = new() };
    internal ValkeySentinel Sentinel { get; } = new() { Metadata = Metadata("cache"), Spec = new() };
    internal WorkloadTarget Target { get; }
    internal InternalCredentialBundle Credentials { get; } = InternalCredentialBundle.Generate(() => "test-only");
    internal List<IKubernetesObject<V1ObjectMeta>> Objects { get; } = [];
    internal Dictionary<string, NodeReadings> Nodes { get; } = [];
    internal V1Secret Tls { get; }
    internal V1Secret Acl { get; }
    internal CertificateIdentity Identity { get; }
    internal Func<ProbeRequest, CancellationToken, Task>? BeforeProbe { get; set; }

    internal ObservationFixture(bool cluster = true, bool populate = true)
    {
        Target = cluster ? new(Cluster) : new(Sentinel);
        using var key = RSA.Create(2048);
        var req = new CertificateRequest("CN=cache", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var san = new SubjectAlternativeNameBuilder();
        san.AddDnsName("*.cache-vkc-peers.ns.svc.cluster.local");
        san.AddDnsName("*.cache-vks-peers.ns.svc.cluster.local");
        san.AddDnsName("*.cache-vks-sent-hl.ns.svc.cluster.local");
        san.AddDnsName(Target.Names.Client);
        san.AddDnsName(Target.Names.Read);
        if (!cluster) san.AddDnsName(Target.Names.SentinelDiscovery);
        san.AddIpAddress(System.Net.IPAddress.Loopback);
        req.CertificateExtensions.Add(san.Build());
        req.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        using var cert = req.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(3));
        Identity = new(cert.SerialNumber, cert.GetCertHashString(HashAlgorithmName.SHA256));
        var pem = Encoding.ASCII.GetBytes(cert.ExportCertificatePem());
        Tls = new()
        {
            Metadata = Metadata(Target.TlsSecret),
            Data = new Dictionary<string, byte[]> { ["tls.crt"] = pem, ["tls.key"] = Encoding.ASCII.GetBytes(key.ExportPkcs8PrivateKeyPem()), ["ca.crt"] = pem }
        };
        Acl = new() { Metadata = Metadata(Target.Names.Acl), Data = Credentials.ToSecretData() };
        Acl.Data["users.acl"] = Encoding.UTF8.GetBytes(ValkeyAclRenderer.RenderData(Credentials, !cluster, false));
        Acl.Data["sentinel-users.acl"] = Encoding.UTF8.GetBytes(ValkeyAclRenderer.RenderSentinel(Credentials, false));
        foreach (var tier in new[] { MemberTier.Core, MemberTier.Reader })
            Acl.Data[PodBuilder.DataConfig(tier)] = Encoding.UTF8.GetBytes(Render(tier).Text);
        var config = new Dictionary<string, string> { [PodBuilder.Guard] = StartupGuardScript.Script };
        if (!cluster) config[PodBuilder.VoterConfig] = Render(MemberTier.Sentinel).Text;
        Objects.AddRange([Acl, Tls, new V1ConfigMap { Metadata = Metadata(Target.Names.Config), Data = config }]);
        for (int i = 0; i < 3; i++)
            Objects.Add(new V1Node { Metadata = new() { Name = $"node{i}", Labels = new Dictionary<string, string> { [Target.Placement.TopologyKey] = $"zone{i}" } } });
        if (!populate) return;
        for (int i = 0; i < 6; i++)
        {
            var role = cluster ? i % 2 == 0 ? MemberRole.Primary : MemberRole.Replica
                : i >= 3 ? MemberRole.Sentinel : i == 0 ? MemberRole.Primary : MemberRole.Replica;
            Add(new(role, i, 1, cluster ? i / 2 : null), Ip(i));
        }
    }

    internal static string Ip(int i) => $"10.0.0.{i + 1}";

    private ManagedConfig Render(MemberTier tier) =>
        Target.Cluster != null ? ValkeyConfigRenderer.RenderCluster(Target.Cluster, tier, Credentials) :
        tier == MemberTier.Sentinel ? ValkeyConfigRenderer.RenderSentinelManaged(Target.Sentinel!) :
        ValkeyConfigRenderer.RenderSentinelData(Target.Sentinel!, tier, Credentials);

    internal void Add(WorkloadMember member, string address)
    {
        int i = member.MemberId;
        var name = Target.Names.Pod(member);
        var voter = member.Tier == MemberTier.Sentinel;
        var template = PodBuilder.Build(Target, member, Render(member.Tier));
        var pod = KubeJsonSerializer.Deserialize<V1Pod>(KubeJsonSerializer.Serialize(template))!;
        pod.Metadata.Uid = name + "-uid";
        pod.Spec.NodeName = $"node{i % 3}";
        pod.Status = new() { Phase = "Running", PodIP = address, Conditions = [new() { Type = "Ready", Status = "True" }] };
        var pvc = new V1PersistentVolumeClaim { Metadata = Metadata(Target.Names.Pvc(member)), Status = new() { Phase = "Bound" } };
        pvc.Metadata.Labels = WorkloadLabels.Member(Target, member, false);
        Objects.AddRange([pod, pvc]);
        var cluster = Target.Names.IsCluster;
        var primary = member.Role == MemberRole.Primary;
        var upstream = new ValkeyEndpoint(Ip(cluster ? i - 1 : 0), 6379);
        RoleInfo role = voter ? new RoleInfo.Sentinel(["mymaster"]) : primary ?
            new RoleInfo.Primary(100, []) : new RoleInfo.Replica(upstream, "connected", 100);
        string mode = voter ? "sentinel" : cluster ? "cluster" : "standalone";
        var acl = Encoding.UTF8.GetString(Acl.Data[voter ? "sentinel-users.acl" : "users.acl"]);
        var users = acl.Split('\n', StringSplitOptions.RemoveEmptyEntries).Select(l => l.Split(' '))
            .ToDictionary(p => p[1], AclUserInfo? (p) => new(p[2] == "on", [p[2]],
                p.Where(t => t.StartsWith('#')).Select(t => t[1..]).ToArray(),
                string.Join(' ', p.Where(t => t[0] is '+' or '-')),
                string.Join(' ', p.Where(t => t.StartsWith('~'))),
                string.Join(' ', p.Where(t => t.StartsWith('&'))), []));
        Version version = new(9, 2, 2);
        var config = ValkeyConfigSchema.AllowedDataDirectives.ToDictionary(p => p.Key, p => p.Value.DefaultValue92);
        if (!voter) config["appendonly"] = "yes";
        config["appendfsync"] = "everysec";
        config["save"] = "";
        config["tls-auto-reload-interval"] = "60";
        Nodes[address] = new NodeReadings(new("valkey", version, i, mode, null), new(version, $"run{i}", mode, 60),
            role, OperatorCredentialUsed.Primary, "digest", users, config, voter || cluster ? $"id{i}" : null,
            Tls: voter ? null : new(Identity.SerialNumber, 3600, null, null),
            Cluster: cluster ? new(new("ok", 16384, 16384, 0, 5, new Dictionary<string, string>()),
                primary ? [Claim(i, i switch { 0 => new(0, 5460), 2 => new(5461, 10922), _ => new(10923, 16383) })] : [], [], []) : null,
            Sentinel: voter ? new(1, false, null, 0) : null, Voter: voter ? Vote(Ip(0)) : null)
        { PeerIdentity = Identity };
    }

    internal static ClusterNode Claim(int i, SlotRange range) => new($"id{i}", Ip(i), ["master"], null, 4, "connected", [range], []);
    internal static SentinelReadings Vote(string address)
    {
        var endpoint = new ValkeyEndpoint(address, 6379);
        return new(new("mymaster", endpoint, ["master"], new Dictionary<string, string>
        {
            ["down-after-milliseconds"] = "5000",
            ["failover-timeout"] = "60000",
            ["parallel-syncs"] = "1",
            ["quorum"] = "2"
        }), [], [], "OK", endpoint);
    }

    internal InMemoryFakeClient Reader()
    {
        var scheme = Scheme.CreateDefault();
        GroupVersionInfo.AddToScheme(scheme);
        return new FakeClientBuilder().WithScheme(scheme).WithObjects(Objects).Build();
    }

    internal Task<ObservedClusterTopology> ObserveCluster(ObservationOptions? options = null, CancellationToken ct = default) =>
        new ClusterObserver(Reader(), this, options).ObserveAsync(Cluster, ct);
    internal Task<ObservedSentinelTopology> ObserveSentinel() => new SentinelObserver(Reader(), this).ObserveAsync(Sentinel);

    public async Task<Observation<NodeReadings>> ProbeAsync(ProbeRequest request, CancellationToken ct = default)
    {
        if (BeforeProbe != null) await BeforeProbe(request, ct);
        return Nodes.TryGetValue(request.Endpoint.Host, out var response)
            ? new Observation<NodeReadings>.Known(response) : new Observation<NodeReadings>.Unreachable("connection refused");
    }
}
