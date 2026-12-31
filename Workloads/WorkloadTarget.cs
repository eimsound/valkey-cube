using k8s.Models;
using KubeMachinery.Apply;
using ValkeyCube.Api.V1alpha1;

namespace ValkeyCube.Workloads;

public sealed class WorkloadTarget
{
    public WorkloadNaming Names { get; }
    public string Namespace { get; }
    public string Uid { get; }
    public string FieldManager => Names.IsCluster ? FieldManagers.ClusterController : FieldManagers.SentinelController;
    public ValkeyClusterSpec? Cluster { get; }
    public ValkeySentinelSpec? Sentinel { get; }
    public ValkeyPlacementSpec Placement => Cluster?.Placement ?? Sentinel!.Placement;
    public ValkeyMetricsSpec Metrics => Cluster?.Metrics ?? Sentinel!.Metrics;
    public ValkeyTlsSpec Tls => Cluster?.Tls ?? Sentinel!.Tls;
    public string TlsSecret => Tls.SecretName ?? Names.Tls;

    internal bool IsReservedSecret(string? name) => name == Names.Acl || name == TlsSecret;

    public WorkloadTarget(ValkeyCluster cluster) : this(ValkeyTargetKinds.ValkeyCluster, cluster.Metadata) =>
        Cluster = cluster.Spec ?? throw new ArgumentException("Missing cluster spec");

    public WorkloadTarget(ValkeySentinel sentinel) : this(ValkeyTargetKinds.ValkeySentinel, sentinel.Metadata) =>
        Sentinel = sentinel.Spec ?? throw new ArgumentException("Missing sentinel spec");

    private WorkloadTarget(string kind, V1ObjectMeta metadata)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(metadata.NamespaceProperty);
        ArgumentException.ThrowIfNullOrWhiteSpace(metadata.Uid);
        Names = new(kind, metadata.Name);
        Namespace = metadata.NamespaceProperty;
        Uid = metadata.Uid;
    }

    public ValkeyStorageSpec Storage(MemberTier tier) => Cluster?.Storage ??
        (tier == MemberTier.Sentinel ? Sentinel?.SentinelStorage : null) ?? Sentinel!.Storage;

    public ValkeyPodSpec Pod(MemberTier tier) => Cluster?.Pod ??
        (tier == MemberTier.Sentinel ? Sentinel?.SentinelPod : null) ?? Sentinel!.Pod;

    internal OwnerReferenceApplyConfiguration Owner(bool controller = true) => new()
    {
        ApiVersion = GroupVersionInfo.GroupVersion.ApiVersion,
        Kind = Names.Kind,
        Name = Names.Name,
        Uid = Uid,
        Controller = controller,
        BlockOwnerDeletion = controller
    };
}
