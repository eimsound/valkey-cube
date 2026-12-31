using k8s.Models;
using KubeMachinery.Apply;
using KubeMachinery.Apply.Builtins.Core.V1;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Workloads.Jobs;

namespace ValkeyCube.Workloads;

public static class PodBuilder
{
    private const int Executable = 365; // 0555
    private const int ReadOnly = 292; // 0444
    private const int SecretMode = 288; // 0440
    internal const string ManagedFieldsHash = WorkloadLabels.Prefix + "pod-fields-hash";
    internal const string ExporterCa = "REDIS_EXPORTER_TLS_CA_CERT_FILE";
    internal const string ExporterCert = "REDIS_EXPORTER_TLS_CLIENT_CERT_FILE";
    internal const string ExporterKey = "REDIS_EXPORTER_TLS_CLIENT_KEY_FILE";
    internal const string ExporterSlotStats = "REDIS_EXPORTER_INCL_CLUSTER_SLOT_STATS";
    internal const string Guard = "guard.sh";
    internal const string VoterConfig = "sentinel-managed.conf";
    internal const string Bootstrap = "sentinel-bootstrap.conf";
    internal static string DataConfig(MemberTier tier) => tier == MemberTier.Reader ? "reader.conf" : "core.conf";

    public static PodApplyConfiguration Build(WorkloadTarget target, WorkloadMember member, ManagedConfig config,
        ColdRestorePodOptions? coldRestore = null)
    {
        return Template(target, member, coldRestore)
            .WithAnnotations(new Dictionary<string, string> { [WorkloadLabels.StaticConfigHash] = config.StaticHash });
    }

    internal static PodApplyConfiguration Template(WorkloadTarget target, WorkloadMember member,
        ColdRestorePodOptions? coldRestore = null)
    {
        var names = target.Names;
        var name = names.Pod(member);
        var voter = member.Tier == MemberTier.Sentinel;
        var pod = target.Pod(member.Tier);
        var mode = names.IsCluster ? "cluster-data" : voter ? "sentinel-voter" : "sentinel-data";
        var port = voter ? ValkeyConfigRenderer.SentinelPort : ValkeyConfigRenderer.DataPort;
        var container = new ContainerApplyConfiguration
        {
            Name = voter ? "sentinel" : "valkey",
            Image = pod.Image,
            ImagePullPolicy = pod.ImagePullPolicy,
            Command = ["/bin/sh", "/etc/valkey/" + Guard],
            Args = [mode, $"{target.Uid}:{name}:{member.Incarnation}"],
            Env = member.ExpectedNativeId is { } id ? [new() { Name = "EXPECTED_NATIVE_ID", Value = id }] : null,
            Ports = [new() { Name = voter ? "sentinel" : "valkey", ContainerPort = port, Protocol = "TCP" }],
            SecurityContext = Security(),
            Resources = Resources(pod.Resources),
            VolumeMounts = [
                new() { Name = "data", MountPath = "/data" },
                new() { Name = "tmp", MountPath = "/tmp" },
                new() { Name = "config", MountPath = "/etc/valkey", ReadOnly = true },
                new() { Name = "acl", MountPath = "/etc/valkey-acl", ReadOnly = true }
            ],
            LivenessProbe = new() { TcpSocket = new() { Port = port }, PeriodSeconds = 10 },
            ReadinessProbe = new() { TcpSocket = new() { Port = port }, PeriodSeconds = 5 },
            StartupProbe = new() { TcpSocket = new() { Port = port }, PeriodSeconds = 10, FailureThreshold = 180 }
        };
        if (names.IsCluster)
            container.Ports.Add(new() { Name = "cluster-bus", ContainerPort = ValkeyConfigRenderer.ClusterBusPort, Protocol = "TCP" });
        var placement = target.Placement;
        var peers = new LabelSelectorApplyConfiguration { MatchLabels = WorkloadLabels.Selector(target, member.Tier, member.ShardId) };
        var strict = placement.StrictZoneQuorum && placement.PreferredZones?.Count > 1;
        // Readers attach to individual shards but serve one pool. Keep hard constraints shard-local.
        var pool = names.IsCluster && member.Tier == MemberTier.Reader
            ? new LabelSelectorApplyConfiguration { MatchLabels = WorkloadLabels.Selector(target, MemberTier.Reader) }
            : peers;
        var spec = new PodSpecApplyConfiguration
        {
            Hostname = name,
            Subdomain = voter ? names.SentinelPeers : names.Peers,
            AutomountServiceAccountToken = false,
            Containers = [container],
            Volumes = Volumes(target, member),
            SecurityContext = new()
            {
                RunAsNonRoot = true,
                RunAsUser = 999,
                RunAsGroup = 999,
                FsGroup = 999,
                SeccompProfile = new() { Type = "RuntimeDefault" }
            },
            ImagePullSecrets = pod.ImagePullSecrets?.Select(s => new LocalObjectReferenceApplyConfiguration { Name = s }).ToList(),
            PriorityClassName = placement.PriorityClassName,
            NodeSelector = placement.NodeSelector,
            Tolerations = placement.Tolerations?.Select(t => new TolerationApplyConfiguration
            {
                Key = t.Key,
                Operator = t.OperatorProperty,
                Value = t.Value,
                Effect = t.Effect,
                TolerationSeconds = t.TolerationSeconds
            }).ToList(),
            Affinity = Affinity(target, pool, member.Role),
            TopologySpreadConstraints = [new()
            {
                MaxSkew = placement.SpreadMaxSkew, TopologyKey = placement.TopologyKey, LabelSelector = strict ? peers : pool,
                WhenUnsatisfiable = strict ? "DoNotSchedule" : "ScheduleAnyway"
            }]
        };
        if (target.Tls.Enabled)
        {
            spec.Volumes.Add(new() { Name = "tls", Secret = new() { SecretName = target.TlsSecret, DefaultMode = SecretMode } });
            container.VolumeMounts.Add(TlsMount());
        }
        if (coldRestore != null)
        {
            if (voter) throw new ArgumentException("Cold restore requires a data member", nameof(member));
            spec.InitContainers = [ColdRestoreBuilder.Build(target, coldRestore, spec.Volumes)];
        }
        if (target.Metrics.Enabled) spec.Containers.Add(Exporter(target, port));
        return PodApplyConfiguration.Create(name, target.Namespace).WithOwnerReferences(target.Owner())
            .WithLabels(WorkloadLabels.Member(target, member, serving: false))
            .WithAnnotations(Annotations(target, pod)).WithSpec(spec);
    }

    // Remember which optional fields we supplied. Admission can add its own metadata,
    // selectors, pull secrets and priority class, so live values alone cannot prove removal.
    private static Dictionary<string, string> Annotations(WorkloadTarget target, ValkeyPodSpec pod)
    {
        var annotations = new Dictionary<string, string>(pod.PodAnnotations ?? []);
        annotations.Remove(WorkloadLabels.StaticConfigHash);
        annotations.Remove(ManagedFieldsHash);
        var common = WorkloadLabels.Common(target);
        var fields = annotations.Keys.Select(k => "annotations/" + k).ToList();
        foreach (var key in (pod.PodLabels ?? []).Keys)
            if (!WorkloadLabels.IsReserved(key) && !common.ContainsKey(key)) fields.Add("labels/" + key);
        foreach (var key in (target.Placement.NodeSelector ?? []).Keys) fields.Add("nodeSelector/" + key);
        if (pod.ImagePullSecrets?.Count > 0) fields.Add("imagePullSecrets");
        if (!string.IsNullOrEmpty(target.Placement.PriorityClassName)) fields.Add("priorityClassName");
        if (fields.Count > 0)
        {
            fields.Sort(StringComparer.Ordinal);
            var bytes = System.Text.Encoding.UTF8.GetBytes(string.Join('\n', fields));
            annotations[ManagedFieldsHash] = Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(bytes));
        }
        return annotations;
    }

    private static List<VolumeApplyConfiguration> Volumes(WorkloadTarget target, WorkloadMember member)
    {
        var tier = member.Tier;
        var voter = tier == MemberTier.Sentinel;
        var acl = voter ? "sentinel-users.acl" : "users.acl";
        List<KeyToPathApplyConfiguration> files = [new() { Key = Guard, Path = Guard, Mode = Executable }];
        if (voter) files.Add(new() { Key = VoterConfig, Path = VoterConfig });
        // Only project the files required by this tier. Never expose raw admin credentials.
        KeyToPathApplyConfiguration secret = voter ? new() { Key = Bootstrap, Path = Bootstrap, Mode = SecretMode } :
            new() { Key = DataConfig(tier), Path = "managed.conf", Mode = SecretMode };
        return [
            new() { Name = "data", PersistentVolumeClaim = new() { ClaimName = target.Names.Pvc(member) } },
            new() { Name = "tmp", EmptyDir = new() },
            new() { Name = "config", Projected = new()
            {
                DefaultMode = ReadOnly,
                Sources = [
                    new() { ConfigMap = new() { Name = target.Names.Config, Items = files } },
                    new() { Secret = new() { Name = target.Names.Acl, Items = [secret], Optional = voter } }
                ]
            } },
            new() { Name = "acl", Secret = new() { SecretName = target.Names.Acl, DefaultMode = SecretMode,
                Items = [new() { Key = acl, Path = acl, Mode = SecretMode }] } }
        ];
    }

    private static AffinityApplyConfiguration? Affinity(WorkloadTarget target, LabelSelectorApplyConfiguration peers, MemberRole role)
    {
        var placement = target.Placement;
        var affinity = new AffinityApplyConfiguration();
        if (role != MemberRole.Reader || target.Names.IsCluster)
        {
            affinity.PodAntiAffinity = new()
            {
                PreferredDuringSchedulingIgnoredDuringExecution = new[] { "kubernetes.io/hostname", placement.TopologyKey }
                    .Distinct().Select(key => new WeightedPodAffinityTermApplyConfiguration
                    {
                        Weight = 100,
                        PodAffinityTerm = new() { TopologyKey = key, LabelSelector = peers }
                    }).ToList()
            };
            if (target.Names.IsCluster && role == MemberRole.Primary)
            {
                // Break ties across shards without adding a second spread constraint on the same key.
                var primaries = WorkloadLabels.Selector(target, MemberTier.Core);
                primaries[WorkloadLabels.Role] = "primary";
                affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution.Add(new()
                {
                    Weight = 1,
                    PodAffinityTerm = new() { TopologyKey = placement.TopologyKey, LabelSelector = new() { MatchLabels = primaries } }
                });
            }
        }
        if (placement.PreferredZones is { Count: > 0 } zones)
            affinity.NodeAffinity = new()
            {
                PreferredDuringSchedulingIgnoredDuringExecution = [new()
                {
                    Weight = 100, Preference = new() { MatchExpressions = [new() { Key = placement.TopologyKey, Operator = "In", Values = zones }] }
                }]
            };
        return affinity.NodeAffinity == null && affinity.PodAntiAffinity == null ? null : affinity;
    }

    private static SecurityContextApplyConfiguration Security() => new()
    {
        AllowPrivilegeEscalation = false,
        ReadOnlyRootFilesystem = true,
        Capabilities = new() { Drop = ["ALL"] }
    };

    private static ResourceRequirementsApplyConfiguration? Resources(ValkeyResourceRequirements? resources) =>
        resources == null ? null : new()
        {
            Requests = resources.Requests?.ToDictionary(p => p.Key, p => new ResourceQuantity(p.Value)),
            Limits = resources.Limits?.ToDictionary(p => p.Key, p => new ResourceQuantity(p.Value))
        };

    private static VolumeMountApplyConfiguration TlsMount() => new() { Name = "tls", MountPath = "/etc/valkey-tls", ReadOnly = true };

    private static ContainerApplyConfiguration Exporter(WorkloadTarget target, int port)
    {
        var tls = target.Tls.Enabled;
        List<EnvVarApplyConfiguration> env = [
            new() { Name = "REDIS_ADDR", Value = $"{(tls ? "rediss" : "redis")}://127.0.0.1:{port}" },
            new() { Name = "REDIS_USER", Value = InternalUsers.Exporter },
            new() { Name = "REDIS_PASSWORD", ValueFrom = new() { SecretKeyRef = new() { Name = target.Names.Acl, Key = InternalUsers.Exporter } } }
        ];
        if (tls)
        {
            env.Add(new() { Name = ExporterCa, Value = "/etc/valkey-tls/ca.crt" });
            if (target.Tls.RequireClientAuth)
            {
                env.Add(new() { Name = ExporterCert, Value = "/etc/valkey-tls/tls.crt" });
                env.Add(new() { Name = ExporterKey, Value = "/etc/valkey-tls/tls.key" });
            }
        }
        if (target.Names.IsCluster && target.Metrics.IncludeClusterSlotStats)
            env.Add(new() { Name = ExporterSlotStats, Value = "true" });
        return new()
        {
            Name = "exporter",
            Image = target.Metrics.Image,
            Resources = Resources(target.Metrics.Resources),
            SecurityContext = Security(),
            Env = env,
            VolumeMounts = tls ? [TlsMount()] : null,
            Ports = [new() { Name = "metrics", ContainerPort = ServiceBuilder.MetricsPort, Protocol = "TCP" }]
        };
    }
}
