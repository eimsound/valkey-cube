using System.Security.Cryptography;
using System.Text;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Protocol;

namespace ValkeyCube.Workloads;

public enum MemberTier { Core, Reader, Sentinel }
public enum MemberRole { Primary, Replica, Reader, Sentinel }

public sealed record WorkloadMember(MemberRole Role, int MemberId, int Incarnation, int? ShardId = null, string? ExpectedNativeId = null)
{
    public MemberTier Tier => Role switch
    {
        MemberRole.Primary or MemberRole.Replica => MemberTier.Core,
        MemberRole.Reader => MemberTier.Reader,
        MemberRole.Sentinel => MemberTier.Sentinel,
        _ => throw new ArgumentOutOfRangeException(nameof(Role))
    };
}

public sealed class WorkloadNaming
{
    public const string DefaultClusterDomain = "cluster.local";

    public string Kind { get; }
    public string Name { get; }
    public bool IsCluster => Kind == ValkeyTargetKinds.ValkeyCluster;
    internal string BackupTopology => IsCluster ? ValkeyToolContract.ClusterTopology : ValkeyToolContract.SentinelTopology;
    private string Prefix => IsCluster ? $"{Name}-vkc-" : $"{Name}-vks-";

    public WorkloadNaming(string kind, string name)
    {
        Kind = kind;
        if (kind is not (ValkeyTargetKinds.ValkeyCluster or ValkeyTargetKinds.ValkeySentinel))
            throw new ArgumentException("Unknown target kind", nameof(kind));
        if (string.IsNullOrEmpty(name) || name.Length > (IsCluster ? 48 : 47) ||
            !char.IsAsciiLetterLower(name[0]) || !ValidLabel(name))
            throw new ArgumentException("Invalid target DNS label or insufficient suffix budget", nameof(name));
        Name = name;
    }

    private static bool ValidLabel(string label) => label.Length > 0 && label[0] != '-' && label[^1] != '-' &&
        label.All(c => char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c == '-');

    internal static bool ValidClusterDomain(string domain) =>
        domain.Length <= 253 && domain.Split('.').All(label => label.Length <= 63 && ValidLabel(label));

    private string Label(string suffix)
    {
        var value = Prefix + suffix;
        return value.Length <= 63 ? value : throw new ArgumentException("Member or shard ID exceeds DNS label budget");
    }

    public string Pod(WorkloadMember member)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(member.MemberId);
        ArgumentOutOfRangeException.ThrowIfNegative(member.Incarnation);
        var id = member.MemberId;
        return (IsCluster, member.Tier, member.ShardId) switch
        {
            (true, MemberTier.Core, >= 0) => Label($"s{member.ShardId}-{id}"),
            (true, MemberTier.Reader, null or >= 0) => Label($"r{id}"),
            (false, MemberTier.Core, null) => Label($"data-{id}"),
            (false, MemberTier.Reader, null) => Label($"read-{id}"),
            (false, MemberTier.Sentinel, null) => Label($"sent-{id}"),
            _ => throw new ArgumentException("Incompatible target, tier and shard")
        };
    }

    public string Peers => Prefix + "peers";
    public string Client => Prefix + (IsCluster ? "client" : "primary");
    public string Read => Prefix + "read";
    public string Metrics => Prefix + "metrics";
    public string Config => Prefix + "cfg";
    public string Acl => Prefix + "acl";
    public string Tls => Prefix + "tls";
    public string Certificate => Prefix + "cert";
    public string ServiceMonitor => Prefix + "sm";
    public string SentinelPeers => SentinelOnly("sent-hl");
    public string SentinelDiscovery => SentinelOnly("sentinel");
    public string DataPdb => SentinelOnly("pdb-data");
    public string SentinelPdb => SentinelOnly("pdb-sent");
    private string SentinelOnly(string suffix) => IsCluster ? throw new InvalidOperationException() : Prefix + suffix;
    public string ShardPdb(int shardId)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(shardId);
        return IsCluster ? Label($"pdb-s{shardId}") : throw new InvalidOperationException();
    }

    public string Pvc(WorkloadMember member) => Pvc(Pod(member), member.Incarnation);
    public static string Pvc(string memberPodName, int incarnation)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(incarnation);
        var pvc = $"{memberPodName}-pvc-{incarnation}";
        if (pvc.Length > 253 || !pvc.Split('.').All(ValidLabel))
            throw new ArgumentException("Invalid PVC DNS subdomain", nameof(memberPodName));
        return pvc;
    }

    public static string BackupJob(string backupName, string backupUid) =>
        BackupResource(backupName, $"job:{backupUid}");

    public static string VolumeSnapshot(string backupName, string backupUid, string shardId, string pvcName) =>
        BackupResource(backupName, $"snapshot:{backupUid}:{shardId}:{pvcName}");

    private static string BackupResource(string name, string identity)
    {
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes($"{name}:{identity}"));
        var stem = name[..Math.Min(name.Length, 42)].Replace('.', '-');
        return $"vkb-{stem}-{Convert.ToHexStringLower(hash.AsSpan(0, 8))}";
    }

    internal static string CaptureName(string shardId)
    {
        var name = $"{Protocol.ValkeyToolContract.SubcommandCapture}-{shardId}";
        if (name.Length > 63 || !ValidLabel(shardId))
            throw new ArgumentException("Invalid shard ID for capture container", nameof(shardId));
        return name;
    }

    private static string ServiceFqdn(string service, string ns, string clusterDomain) =>
        $"{service}.{ns}.svc.{clusterDomain}";

    internal static IEnumerable<string> ServiceDnsNames(string service, string ns, string clusterDomain)
    {
        yield return service;
        yield return $"{service}.{ns}.svc";
        yield return ServiceFqdn(service, ns, clusterDomain);
    }

    public static string PodFqdn(string podName, string headlessServiceName, string ns, string clusterDomain = DefaultClusterDomain) =>
        $"{podName}.{ServiceFqdn(headlessServiceName, ns, clusterDomain)}";
}
