namespace ValkeyCube.Workloads;

public static class FieldManagers
{
    public const string OperationExecutor = "valkey-operation-executor";
    public const string ShardAutoscaler = "valkey-shard-autoscaler";
    public const string ClusterController = "valkey-cluster-controller";
    public const string SentinelController = "valkey-sentinel-controller";
    public const string ClusterRoleLabels = "valkey-cluster-role-labels";
    public const string SentinelRoleLabels = "valkey-sentinel-role-labels";
    public const string UserController = "valkey-user-controller";
    public const string BackupController = "valkey-backup-controller";
    public const string ScheduledBackupController = "valkey-scheduledbackup-controller";
    public const string RestoreController = "valkey-restore-controller";
}
