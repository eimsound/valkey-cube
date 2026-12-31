using ValkeyCube.Api.V1alpha1;

namespace ValkeyCube.Workloads;

public static class WorkloadLabels
{
    public const string Prefix = "valkey-cube.io/";
    public const string Kind = Prefix + "kind";
    public const string Target = Prefix + "target";
    public const string TargetUid = Prefix + "target-uid";
    public const string Tier = Prefix + "tier";
    public const string Serving = Prefix + "serving";
    public const string PendingRole = "pending";
    public const string Role = Prefix + "role";
    public const string ShardId = Prefix + "shard-id";
    public const string MemberId = Prefix + "member-id";
    public const string Incarnation = Prefix + "incarnation";
    public const string Component = Prefix + "component";
    public const string StaticConfigHash = Prefix + "static-config-hash";

    public const string Backup = Prefix + "backup";
    public const string BackupUid = Prefix + "backup-uid";

    public static Dictionary<string, string> ForBackup(WorkloadTarget target, ValkeyBackup backup)
    {
        var metadata = backup.Metadata;
        ArgumentException.ThrowIfNullOrWhiteSpace(metadata.Name);
        ArgumentException.ThrowIfNullOrWhiteSpace(metadata.Uid);
        if (metadata.NamespaceProperty != target.Namespace || backup.Spec?.TargetRef.Kind != target.Names.Kind ||
            backup.Spec.TargetRef.Name != target.Names.Name ||
            (backup.Status?.TargetUid is { } uid && uid != target.Uid))
            throw new ArgumentException("Backup does not match the target", nameof(backup));

        var labels = Common(target);
        labels[Component] = "backup";
        labels[Backup] = metadata.Name.Length <= 63 ? metadata.Name : WorkloadNaming.BackupJob(metadata.Name, metadata.Uid);
        labels[BackupUid] = metadata.Uid;
        return labels;
    }

    public static string FormatReaderSelector(string kind, string name)
    {
        var names = new WorkloadNaming(kind, name);
        return $"{Kind}={names.Kind},{Target}={names.Name},{Tier}=reader";
    }

    public static Dictionary<string, string> Selector(WorkloadTarget target, MemberTier? tier = null, int? shardId = null)
    {
        Dictionary<string, string> labels = new()
        {
            [Kind] = target.Names.Kind,
            [Target] = target.Names.Name,
            [TargetUid] = target.Uid
        };
        if (tier.HasValue) labels[Tier] = tier.Value.ToString().ToLowerInvariant();
        if (shardId.HasValue) labels[ShardId] = shardId.Value.ToString();
        return labels;
    }

    internal static bool IsReserved(string key) => key.StartsWith(Prefix, StringComparison.Ordinal);

    internal static bool IsManagedAppLabel(string key) =>
        key is "app.kubernetes.io/name" or "app.kubernetes.io/instance" or "app.kubernetes.io/managed-by";

    public static Dictionary<string, string> Common(WorkloadTarget target, Dictionary<string, string>? extra = null)
    {
        var labels = Selector(target);
        labels["app.kubernetes.io/name"] = "valkey-cube";
        labels["app.kubernetes.io/instance"] = target.Names.Name;
        labels["app.kubernetes.io/managed-by"] = "valkey-cube";
        foreach (var (key, value) in extra ?? [])
            if (!IsReserved(key)) labels.TryAdd(key, value);
        return labels;
    }

    // Cluster core role also drives placement. Serving remains independently gated.
    public static string RoleValue(WorkloadMember member, bool serving) =>
        serving || member.Tier == MemberTier.Sentinel || member is { Tier: MemberTier.Core, ShardId: not null }
            ? member.Role.ToString().ToLowerInvariant() : PendingRole;

    public static Dictionary<string, string> Member(WorkloadTarget target, WorkloadMember member, bool pod = true, bool serving = true)
    {
        var labels = Common(target, pod ? target.Pod(member.Tier).PodLabels : null);
        labels[Tier] = member.Tier.ToString().ToLowerInvariant();
        if (member.ShardId.HasValue) labels[ShardId] = member.ShardId.Value.ToString();
        labels[MemberId] = member.MemberId.ToString();
        labels[Incarnation] = member.Incarnation.ToString();
        if (pod)
        {
            labels[Role] = RoleValue(member, serving);
            if (serving && member.Tier != MemberTier.Sentinel) labels[Serving] = "true";
            labels[Component] = member.Tier == MemberTier.Sentinel ? "sentinel" : "data";
        }
        return labels;
    }
}
