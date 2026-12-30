using System.Net;
using ControllerRuntime.Client;
using k8s;
using k8s.Models;
using KubeMachinery.Meta;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

internal sealed record Inventory(List<ObservedMember> Members, List<ObservedMember> Retained,
    List<string> Conflicts, bool HasVolumes);

internal sealed class KubernetesInventoryReader(IReader reader, WorkloadTarget target)
{
    private readonly Dictionary<string, Observation<string>> zones = [];
    private readonly Dictionary<string, string> selector = WorkloadLabels.Selector(target);

    internal async Task<Inventory> ReadAsync(IReadOnlyList<ValkeyMemberRecord> records,
        DesiredArtifacts desired, CancellationToken ct)
    {
        var options = new ListOptions { Namespace = target.Namespace, LabelSelectorObject = new() { MatchLabels = selector } };
        var pods = (await reader.ListAsync<V1Pod>(options, ct)).ToDictionary(p => p.Metadata.Name);
        var claims = (await reader.ListAsync<V1PersistentVolumeClaim>(options, ct)).ToDictionary(p => p.Metadata.Name);
        var inventory = new Inventory([], [], [], claims.Count > 0);
        var status = new Dictionary<string, ValkeyMemberRecord>();
        foreach (var record in records)
        {
            if (!status.TryAdd(record.Name, record)) inventory.Conflicts.Add($"Duplicate member {record.Name}");
            await IncludeAsync(pods, record.Name, ct);
            if (record.PvcName != null) await IncludeAsync(claims, record.PvcName, ct);
        }

        foreach (var name in pods.Keys.Union(status.Keys).Order(StringComparer.Ordinal))
        {
            var record = status.GetValueOrDefault(name);
            var pod = pods.GetValueOrDefault(name);
            var pvcName = record?.PvcName ?? pod?.Spec?.Volumes?.FirstOrDefault(v => v.Name == "data")?.PersistentVolumeClaim?.ClaimName;
            var member = Identity(record, pod?.Metadata, pvcName == null ? null : claims.GetValueOrDefault(pvcName)?.Metadata);
            if (member == null)
            {
                inventory.Conflicts.Add($"Incomplete member identity for {name}");
                continue;
            }
            pvcName ??= target.Names.Pvc(member);
            await IncludeAsync(claims, pvcName, ct);
            claims.Remove(pvcName, out var claim);
            inventory.Members.Add(await InspectAsync(name, member, record, pod, pvcName, claim, desired, ct));
        }

        foreach (var claim in claims.Values.OrderBy(c => c.Metadata.Name, StringComparer.Ordinal))
        {
            var member = Identity(null, null, claim.Metadata);
            if (member == null) inventory.Conflicts.Add($"Unidentified claim {claim.Metadata.Name}");
            else inventory.Retained.Add(await InspectAsync(target.Names.Pod(member), member, null, null,
                claim.Metadata.Name, claim, desired, ct));
        }
        return inventory;
    }

    private async Task IncludeAsync<T>(Dictionary<string, T> objects, string name, CancellationToken ct)
        where T : class, IKubernetesObject<V1ObjectMeta>
    {
        if (objects.ContainsKey(name)) return;
        try { objects[name] = await reader.GetAsync<T>(new(target.Namespace, name), ct); }
        catch (Exception e) when (KubeErrorHelper.IsNotFound(e)) { }
    }

    private static string? Label(V1ObjectMeta? metadata, string key) =>
        metadata?.Labels?.TryGetValue(key, out var value) == true ? value : null;

    private WorkloadMember? Identity(ValkeyMemberRecord? record, V1ObjectMeta? pod, V1ObjectMeta? claim)
    {
        string? Read(string key) => Label(pod, key) ?? Label(claim, key);
        int? Number(string key) => int.TryParse(Read(key), out var n) ? n : null;
        var id = record?.MemberId ?? Number(WorkloadLabels.Prefix + "member-id");
        var incarnation = record?.Incarnation ?? Number(WorkloadLabels.Prefix + "incarnation");
        var shard = record?.ShardId ?? Number(WorkloadLabels.ShardId);
        if (!Enum.TryParse<MemberTier>(record?.Tier ?? Read(WorkloadLabels.Tier), true, out var tier) ||
            !Enum.IsDefined(tier) || id is not >= 0 || incarnation is not >= 0) return null;
        var role = tier switch
        {
            MemberTier.Reader => MemberRole.Reader,
            MemberTier.Sentinel => MemberRole.Sentinel,
            _ => MemberRole.Primary
        };
        var member = new WorkloadMember(role, id.Value, incarnation.Value, shard);
        try { _ = target.Names.Pod(member); }
        catch (ArgumentException) { return null; }
        return member;
    }

    private async Task<ObservedMember> InspectAsync(string name, WorkloadMember member, ValkeyMemberRecord? record,
        V1Pod? pod, string pvcName, V1PersistentVolumeClaim? claim, DesiredArtifacts desired, CancellationToken ct)
    {
        ObjectPresence Presence(V1ObjectMeta? metadata, string? recordedUid, string expectedName)
        {
            if (metadata == null) return ObjectPresence.Missing;
            if (metadata.Name != expectedName || recordedUid != null && recordedUid != metadata.Uid ||
                metadata.OwnerReferences?.Any(o => o.Controller == true && o.Uid != target.Uid) == true ||
                selector.Any(k => Label(metadata, k.Key) != k.Value)) return ObjectPresence.Conflicting;
            foreach (var (key, value) in WorkloadLabels.Member(target, member, pod: false))
                if (key.StartsWith(WorkloadLabels.Prefix, StringComparison.Ordinal) && Label(metadata, key) != value)
                    return ObjectPresence.Conflicting;
            return ObjectPresence.Present;
        }

        var metadata = pod?.Metadata;
        var status = pod?.Status;
        var zone = await ZoneAsync(pod?.Spec?.NodeName, ct);
        var expectedHash = desired.StaticHash(member.Tier);
        var hash = metadata?.Annotations?.TryGetValue(WorkloadLabels.StaticConfigHash, out var annotation) == true ? annotation : null;
        var mount = pod?.Spec?.Volumes?.FirstOrDefault(v => v.Name == "data")?.PersistentVolumeClaim?.ClaimName;
        var podPresence = mount != null && mount != pvcName ? ObjectPresence.Conflicting :
            Presence(metadata, record?.PodUid, target.Names.Pod(member));
        return new(name, member.Tier, member.ShardId, member.MemberId, member.Incarnation, record?.NativeId, record?.PodUid, record?.PvcUid,
            podPresence, metadata?.Uid, metadata?.ResourceVersion, status?.Phase,
            IPAddress.TryParse(status?.PodIP, out var ip) ? ip.ToString() : null,
            status?.Conditions?.Any(c => c.Type == "Ready" && c.Status == "True") == true,
            metadata?.DeletionTimestamp != null, Guard(status), zone, Label(metadata, WorkloadLabels.Role),
            pod != null && expectedHash != null && expectedHash != hash, pvcName,
            Presence(claim?.Metadata, record?.PvcUid, target.Names.Pvc(member)), claim?.Metadata.Uid,
            claim?.Status?.Phase == "Bound", claim?.Status?.Phase,
            new Observation<ObservedNodeRuntime>.Unknown("No eligible Pod endpoint"));
    }

    private static GuardBlockReason? Guard(V1PodStatus? status)
    {
        foreach (var c in status?.ContainerStatuses ?? [])
        {
            if (c.Name is not ("valkey" or "sentinel")) continue;
            var code = c.State?.Terminated?.ExitCode ?? (c.State?.Waiting != null ? c.LastState?.Terminated?.ExitCode : null);
            if (code == 78) return GuardBlockReason.VolumeIncarnationMismatch;
            if (code == 79) return GuardBlockReason.NativeIdentityMismatch;
        }
        return null;
    }

    private async Task<Observation<string>> ZoneAsync(string? nodeName, CancellationToken ct)
    {
        if (string.IsNullOrEmpty(nodeName)) return new Observation<string>.Unknown("Pod not yet scheduled");
        if (zones.TryGetValue(nodeName, out var cached)) return cached;
        try
        {
            var node = await reader.GetAsync<V1Node>(new(string.Empty, nodeName), ct);
            return zones[nodeName] = Label(node.Metadata, target.Placement.TopologyKey) is { Length: > 0 } zone
                ? new Observation<string>.Known(zone) : new Observation<string>.Unknown("Missing topology label");
        }
        catch (Exception e) when (!ct.IsCancellationRequested)
        {
            return zones[nodeName] = new Observation<string>.Unknown($"Node inaccessible ({e.GetType().Name})");
        }
    }
}
