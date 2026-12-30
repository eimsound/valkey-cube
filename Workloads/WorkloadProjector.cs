using System.Net;
using System.Text;
using ControllerRuntime.Client;
using System.Text.Json.Nodes;
using KubeMachinery.Schema;
using KubeMachinery.Serialization;
using KubeMachinery.Apply.Builtins.Policy.V1;
using KubeMachinery.Apply;
using KubeMachinery.Apply.Builtins.Core.V1;
using KubeMachinery.Meta;

namespace ValkeyCube.Workloads;

public sealed class WorkloadProjector(IKubeClient client, WorkloadTarget target)
{
    public async Task ApplyAsync(IApplyConfiguration resource, CancellationToken ct)
    {
        if (resource.Namespace != target.Namespace) throw new ArgumentException("Resource outside target namespace");
        var manager = target.FieldManager;
        var desired = KubeJsonSerializer.Serialize(resource, resource.GetType());
        // ApplyAsync populates its input with the full response. Keep caller intent sparse across retries.
        var request = (IApplyConfiguration)KubeJsonSerializer.Deserialize(desired, resource.GetType())!;
        try
        {
            var live = await client.GetAsync(new(target.Namespace, resource.Name!),
                new UnstructuredObject { ApiVersion = resource.ApiVersion!, Kind = resource.Kind! }, ct);
            if (live.Metadata.Labels?.TryGetValue(WorkloadLabels.TargetUid, out var uid) != true || uid != target.Uid)
                throw new InvalidOperationException($"Foreign {resource.Kind} {resource.Name}. Check target UID and incarnation.");
            // Compare only this manager's fields, including fields that should be relinquished.
            IApplyConfiguration owned = resource switch
            {
                PodApplyConfiguration => PodApplyConfiguration.Extract(live, manager),
                ServiceApplyConfiguration => ServiceApplyConfiguration.Extract(live, manager),
                PersistentVolumeClaimApplyConfiguration => PersistentVolumeClaimApplyConfiguration.Extract(live, manager),
                PodDisruptionBudgetApplyConfiguration => PodDisruptionBudgetApplyConfiguration.Extract(live, manager),
                SecretApplyConfiguration => SecretApplyConfiguration.Extract(live, manager),
                ConfigMapApplyConfiguration => ConfigMapApplyConfiguration.Extract(live, manager),
                _ => throw new ArgumentException("Unsupported workload resource")
            };
            var current = JsonNode.Parse(KubeJsonSerializer.Serialize(owned, owned.GetType()))!.AsObject();
            current.Remove("status"); // The workload manager never projects the status subresource.
            if (JsonNode.DeepEquals(JsonNode.Parse(desired), current)) return;
            if (request is PersistentVolumeClaimApplyConfiguration pvc) pvc.WithUid(live.Metadata.Uid);
        }
        catch (Exception ex) when (KubeErrorHelper.IsNotFound(ex)) { }
        await client.ApplyAsync(request, new ApplyOptions { FieldManager = manager }, ct);
    }

    public async Task ApplyInfrastructureAsync(IEnumerable<int>? shardIds, CancellationToken ct)
    {
        foreach (var service in ServiceBuilder.Build(target)) await ApplyAsync(service, ct);
        foreach (var budget in PdbBuilder.Build(target, shardIds)) await ApplyAsync(budget, ct);
    }

    public async Task ApplyFilesAsync(InternalCredentialBundle credentials, IEnumerable<ApplicationUser> users,
        IPAddress? initialPrimaryIp, CancellationToken ct)
    {
        var names = target.Names;
        var data = credentials.ToSecretData();
        var config = new Dictionary<string, string> { [PodBuilder.Guard] = StartupGuardScript.Script };
        data["users.acl"] = Encoding.UTF8.GetBytes(ValkeyAclRenderer.RenderData(credentials, !names.IsCluster, target.Metrics.Enabled, users));
        foreach (var tier in new[] { MemberTier.Core, MemberTier.Reader })
            data[PodBuilder.DataConfig(tier)] = Encoding.UTF8.GetBytes(Render(tier, credentials).Text);

        if (target.Sentinel is { } sentinel)
        {
            config[PodBuilder.VoterConfig] = ValkeyConfigRenderer.RenderSentinelManaged(sentinel).Text;
            data["sentinel-users.acl"] = Encoding.UTF8.GetBytes(ValkeyAclRenderer.RenderSentinel(credentials, target.Metrics.Enabled));
            // Sentinel data Pods can start before the initial primary has an IP.
            if (initialPrimaryIp != null)
                data[PodBuilder.Bootstrap] = Encoding.UTF8.GetBytes(ValkeyConfigRenderer.RenderSentinelBootstrap(sentinel, initialPrimaryIp, credentials));
        }
        await ApplyAsync(ConfigMapApplyConfiguration.Create(names.Config, target.Namespace)
            .WithLabels(WorkloadLabels.Common(target)).WithOwnerReferences(target.Owner()).WithData(config), ct);
        await ApplyAsync(SecretApplyConfiguration.Create(names.Acl, target.Namespace)
            .WithLabels(WorkloadLabels.Common(target)).WithOwnerReferences(target.Owner()).WithData(data), ct);
    }

    public async Task ApplyMemberAsync(WorkloadMember member, InternalCredentialBundle credentials, CancellationToken ct)
    {
        var claim = PvcBuilder.Build(target, member);
        var pod = PodBuilder.Build(target, member, Render(member.Tier, credentials));
        await ApplyAsync(claim, ct);
        await ApplyAsync(pod, ct);
    }

    private ManagedConfig Render(MemberTier tier, InternalCredentialBundle credentials) =>
        target.Cluster is { } cluster ? ValkeyConfigRenderer.RenderCluster(cluster, tier, credentials) :
        tier == MemberTier.Sentinel ? ValkeyConfigRenderer.RenderSentinelManaged(target.Sentinel!) :
        ValkeyConfigRenderer.RenderSentinelData(target.Sentinel!, tier, credentials);
}
