using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Schema;
using KubeMachinery.Serialization;
using KubeMachinery.Apply.Builtins.Policy.V1;
using KubeMachinery.Apply;
using KubeMachinery.Apply.Builtins.Core.V1;
using KubeMachinery.Meta;
using ValkeyCube.Workloads.Jobs;

namespace ValkeyCube.Workloads;

internal sealed class PodCreationRejectedException : Exception;

public sealed class WorkloadProjector(IKubeClient client, WorkloadTarget target)
{
    internal string? CreatedPodUid { get; private set; }
    internal Action? BeforeWrite { get; init; }

    public async Task ApplyAsync(IApplyConfiguration resource, CancellationToken ct)
    {
        if (resource.Namespace != target.Namespace) throw new ArgumentException("Resource outside target namespace");
        if (resource is PodApplyConfiguration pod)
        {
            await EnsurePodAsync(pod.Name!, () => pod, ct);
            return;
        }
        var manager = target.FieldManager;
        var desired = KubeJsonSerializer.Serialize(resource, resource.GetType());
        // ApplyAsync populates its input with the full response. Keep caller intent sparse across retries.
        var request = (IApplyConfiguration)KubeJsonSerializer.Deserialize(desired, resource.GetType())!;
        try
        {
            var live = await client.GetAsync(new(target.Namespace, resource.Name!),
                new UnstructuredObject { ApiVersion = resource.ApiVersion!, Kind = resource.Kind! }, ct);
            VerifyOwner(live.Metadata.Labels, resource.Kind!, resource.Name!);
            // Compare only this manager's fields, including fields that should be relinquished.
            IApplyConfiguration owned = resource switch
            {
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
        BeforeWrite?.Invoke();
        await client.ApplyAsync(request, new ApplyOptions { FieldManager = manager }, ct);
    }

    public async Task ApplyInfrastructureAsync(IEnumerable<int>? shardIds, CancellationToken ct,
        MemberRole readRole = MemberRole.Replica)
    {
        foreach (var service in ServiceBuilder.Build(target, readRole)) await ApplyAsync(service, ct);
        if (!target.Metrics.Enabled)
        {
            try
            {
                var service = await client.GetAsync<V1Service>(new(target.Namespace, target.Names.Metrics), ct);
                if (service.Metadata.OwnerReferences?.Any(o => o.Uid == target.Uid && o.Controller == true) == true)
                {
                    BeforeWrite?.Invoke();
                    await client.DeleteAsync(service, new DeleteOptions { PreconditionsUid = service.Metadata.Uid }, ct);
                }
            }
            catch (Exception e) when (KubeErrorHelper.IsNotFound(e)) { }
        }
        var active = shardIds?.ToHashSet();
        foreach (var budget in PdbBuilder.Build(target, active)) await ApplyAsync(budget, ct);
        if (!target.Names.IsCluster || active == null) return;

        // Legacy budgets carry the shard ID only in the selector and generated name.
        var options = new ListOptions
        {
            Namespace = target.Namespace,
            LabelSelectorObject = new() { MatchLabels = WorkloadLabels.Selector(target) }
        };
        var prefix = target.Names.ShardPdb(0)[..^1];
        foreach (var budget in await client.ListAsync<V1PodDisruptionBudget>(options, ct))
        {
            var meta = budget.Metadata;
            VerifyOwner(meta.Labels, budget.Kind, meta.Name);
            if (meta.Name.StartsWith(prefix, StringComparison.Ordinal) &&
                int.TryParse(meta.Name.AsSpan(prefix.Length), out int id) && id >= 0)
            {
                if (meta.Name != target.Names.ShardPdb(id)) continue;
            }
            else if (!meta.Labels.TryGetValue(WorkloadLabels.ShardId, out var label) ||
                !int.TryParse(label, out id) || id < 0) continue;
            if (active.Contains(id)) continue;
            BeforeWrite?.Invoke();
            try { await client.DeleteAsync(budget, new DeleteOptions { PreconditionsUid = meta.Uid }, ct); }
            catch (Exception e) when (KubeErrorHelper.IsNotFound(e)) { }
        }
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

    public async Task ApplyMemberAsync(WorkloadMember member, InternalCredentialBundle credentials, CancellationToken ct,
        ColdRestorePodOptions? coldRestore = null)
    {
        await ApplyAsync(PvcBuilder.Build(target, member), ct);
        await EnsurePodAsync(target.Names.Pod(member),
            () => PodBuilder.Build(target, member, Render(member.Tier, credentials), coldRestore), ct);
    }

    // A returning member must never provision a replacement claim. Recheck the
    // original volume through the API reader before the create-only Pod write.
    internal async Task<bool> RecreatePodAsync(WorkloadMember member, InternalCredentialBundle credentials,
        string expectedPvcUid, bool requireBound, IReader reader, CancellationToken ct, bool isolated = false)
    {
        V1PersistentVolumeClaim claim;
        try { claim = await reader.GetAsync<V1PersistentVolumeClaim>(new(target.Namespace, target.Names.Pvc(member)), ct); }
        catch (Exception ex) when (KubeErrorHelper.IsNotFound(ex)) { return false; }
        var meta = claim.Metadata;
        if (meta.Uid != expectedPvcUid || meta.DeletionTimestamp != null || claim.Status?.Phase == "Lost" ||
            requireBound && claim.Status?.Phase != "Bound" ||
            meta.OwnerReferences?.Any(o => o.Controller == true && o.Uid != target.Uid) == true ||
            WorkloadLabels.Member(target, member, pod: false).Any(p => p.Key.StartsWith(WorkloadLabels.Prefix, StringComparison.Ordinal) &&
                (meta.Labels?.TryGetValue(p.Key, out var value) != true || value != p.Value))) return false;

        // The plan observed absence. Even an owned Pod now has an unverified UID.
        try
        {
            await reader.GetAsync<V1Pod>(new(target.Namespace, target.Names.Pod(member)), ct);
            return false;
        }
        catch (Exception ex) when (KubeErrorHelper.IsNotFound(ex)) { }
        var desired = PodBuilder.Build(target, member, Render(member.Tier, credentials));
        if (isolated) desired.Metadata!.Labels![WorkloadLabels.Serving] = "false";
        await CreatePodAsync(desired, ct);
        return true;
    }

    private void VerifyOwner(IDictionary<string, string>? labels, string kind, string name)
    {
        if (labels?.TryGetValue(WorkloadLabels.TargetUid, out var uid) != true || uid != target.Uid)
            throw new InvalidOperationException($"Foreign {kind} {name}. Check target UID and incarnation.");
    }

    private async Task<V1Pod> GetOwnedPodAsync(string name, CancellationToken ct)
    {
        var pod = await client.GetAsync<V1Pod>(new(target.Namespace, name), ct);
        VerifyOwner(pod.Metadata.Labels, "Pod", name);
        return pod;
    }

    private async Task EnsurePodAsync(string name, Func<PodApplyConfiguration> build, CancellationToken ct)
    {
        try
        {
            // The existing spec and static hash describe the running incarnation until replacement.
            await GetOwnedPodAsync(name, ct);
        }
        catch (Exception ex) when (KubeErrorHelper.IsNotFound(ex))
        {
            await CreatePodAsync(build(), ct);
        }
    }

    private async Task CreatePodAsync(PodApplyConfiguration desired, CancellationToken ct)
    {
        // POST cannot overwrite a Pod created between the read and the write.
        var pod = KubeJsonSerializer.Deserialize<V1Pod>(KubeJsonSerializer.Serialize(desired))!;
        BeforeWrite?.Invoke();
        try
        {
            await client.CreateAsync(pod, new() { FieldManager = target.FieldManager }, ct);
            CreatedPodUid = pod.Metadata.Uid;
        }
        catch (KubeApiException e) when (e.StatusCode is HttpStatusCode.BadRequest or HttpStatusCode.Unauthorized
            or HttpStatusCode.Forbidden or HttpStatusCode.UnprocessableEntity or HttpStatusCode.TooManyRequests)
        {
            // Only the create response proves rejection. A PVC write or Pod GET
            // can return the same status code earlier in ApplyMemberAsync.
            throw new PodCreationRejectedException();
        }
    }

    public Task SyncMemberRoleLabelAsync(WorkloadMember member, CancellationToken ct) =>
        SyncLabelsAsync(member, member.Role.ToString().ToLowerInvariant(), false, null, ct);

    internal Task<bool> TrySyncMemberRoleLabelAsync(WorkloadMember member, CancellationToken ct, bool serving, string? expectedPodUid) =>
        SyncLabelsAsync(member, WorkloadLabels.RoleValue(member, serving), serving, expectedPodUid, ct);

    private async Task<bool> SyncLabelsAsync(WorkloadMember member, string role, bool serving, string? expectedPodUid, CancellationToken ct)
    {
        if (serving) ArgumentException.ThrowIfNullOrEmpty(expectedPodUid);
        var name = target.Names.Pod(member);
        var pod = await client.GetAsync<V1Pod>(new(target.Namespace, name), ct);
        if (expectedPodUid != null && expectedPodUid != pod.Metadata.Uid) return false;
        VerifyOwner(pod.Metadata.Labels, "Pod", name);
        if (pod.Metadata.Labels.TryGetValue(WorkloadLabels.Role, out var current) && current == role &&
            (pod.Metadata.Labels.TryGetValue(WorkloadLabels.Serving, out var enabled) && enabled == "true") == serving) return true;

        // Transfer only routing labels to their own manager, conditional on the Pod we observed.
        var patch = PodApplyConfiguration.Create(name, target.Namespace)
            .WithUid(pod.Metadata.Uid).WithResourceVersion(pod.Metadata.ResourceVersion)
            .WithLabels(new Dictionary<string, string>
            {
                [WorkloadLabels.Role] = role,
                [WorkloadLabels.Serving] = serving ? "true" : "false"
            });
        var manager = target.Names.IsCluster ? FieldManagers.ClusterRoleLabels : FieldManagers.SentinelRoleLabels;
        BeforeWrite?.Invoke();
        await client.ApplyAsync(patch, new() { FieldManager = manager, Force = true }, ct);
        return true;
    }

    private ManagedConfig Render(MemberTier tier, InternalCredentialBundle credentials) =>
        target.Cluster is { } cluster ? ValkeyConfigRenderer.RenderCluster(cluster, tier, credentials) :
        tier == MemberTier.Sentinel ? ValkeyConfigRenderer.RenderSentinelManaged(target.Sentinel!) :
        ValkeyConfigRenderer.RenderSentinelData(target.Sentinel!, tier, credentials);
}
