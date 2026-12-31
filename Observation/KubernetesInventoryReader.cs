using System.Net;
using ControllerRuntime.Client;
using k8s;
using k8s.Models;
using KubeMachinery.Meta;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

internal sealed record Inventory(List<ObservedMember> Members, List<ObservedMember> Retained,
    List<string> Conflicts, bool HasVolumes)
{
    // A status record may outlive its scaled-in Pod. Keep missing desired members
    // in the health assessment, but separate surplus claims with no live Pod.
    internal void SeparateRetained(List<ObservedMember> orphans)
    {
        var claims = orphans.Where(m => m.PodPresence == ObjectPresence.Missing &&
            m.PvcPresence == ObjectPresence.Present).ToHashSet();
        if (claims.Count == 0) return;
        Retained.AddRange(claims.OrderBy(m => m.PvcName, StringComparer.Ordinal));
        orphans.RemoveAll(claims.Contains);
        Members.RemoveAll(claims.Contains);
    }
}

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
            // preview.2 backup Jobs copied the target selector onto their Pods. A
            // recorded name must still be inspected even if a Job now occupies it.
            if (record == null && pod != null && IsBackupPod(pod)) continue;
            var pvcName = record?.PvcName ?? pod?.Spec?.Volumes?.FirstOrDefault(v => v.Name == "data")?.PersistentVolumeClaim?.ClaimName;
            var member = Identity(record, pod?.Metadata, pvcName == null ? null : claims.GetValueOrDefault(pvcName)?.Metadata);
            if (member == null)
            {
                inventory.Conflicts.Add($"Incomplete member identity for {name}");
                continue;
            }
            pvcName = record?.PvcName ?? target.Names.Pvc(member);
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

    private static bool IsBackupPod(V1Pod pod)
    {
        var meta = pod.Metadata;
        if (Label(meta, WorkloadLabels.Component) != "backup" ||
            string.IsNullOrEmpty(Label(meta, WorkloadLabels.BackupUid))) return false;

        // Mixed identities still need the normal member and ownership checks.
        return !meta.Labels.Keys.Any(key => key is WorkloadLabels.Tier or WorkloadLabels.Role or
                WorkloadLabels.MemberId or WorkloadLabels.Incarnation or WorkloadLabels.ShardId) &&
            meta.OwnerReferences?.Any(o => o.Controller == true && o.Kind != "Job") != true &&
            pod.Spec?.Volumes?.Any(v => v.Name == "data" && v.PersistentVolumeClaim != null) != true;
    }

    private WorkloadMember? Identity(ValkeyMemberRecord? record, V1ObjectMeta? pod, V1ObjectMeta? claim)
    {
        string? Read(string key) => Label(pod, key) ?? Label(claim, key);
        int? Number(string key) => int.TryParse(Read(key), out var n) ? n : null;
        var id = record?.MemberId ?? Number(WorkloadLabels.MemberId);
        var incarnation = record?.Incarnation ?? Number(WorkloadLabels.Incarnation);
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
        var podPresence = pod != null && (mount != target.Names.Pvc(member) || mount != pvcName) ? ObjectPresence.Conflicting :
            Presence(metadata, record?.PodUid, target.Names.Pod(member));
        var main = pod?.Spec?.Containers?.FirstOrDefault(c => c.Name == (member.Tier == MemberTier.Sentinel ? "sentinel" : "valkey"));
        var exporter = pod?.Spec?.Containers?.FirstOrDefault(c => c.Name == "exporter");
        var staticDrift = pod != null && expectedHash != null && expectedHash != hash;
        var imageDrift = pod != null && (main?.Image != target.Pod(member.Tier).Image ||
            (exporter != null) != target.Metrics.Enabled || exporter != null && exporter.Image != target.Metrics.Image);
        var templateDrift = staticDrift || imageDrift || pod != null && TemplateDrifted(pod.Spec, member);
        return new(name, member.Tier, member.ShardId, member.MemberId, member.Incarnation, record?.NativeId, record?.PodUid, record?.PvcUid,
            podPresence, metadata?.Uid, metadata?.ResourceVersion, status?.Phase,
            IPAddress.TryParse(status?.PodIP, out var ip) ? ip.ToString() : null,
            status?.Conditions?.Any(c => c.Type == "Ready" && c.Status == "True") == true,
            metadata?.DeletionTimestamp != null, Guard(status), zone, Label(metadata, WorkloadLabels.Role),
            staticDrift, main?.Image, exporter?.Image, imageDrift, templateDrift, pvcName,
            Presence(claim?.Metadata, record?.PvcUid, target.Names.Pvc(member)), claim?.Metadata.Uid,
            claim?.Status?.Phase == "Bound", claim?.Status?.Phase,
            new Observation<ObservedNodeRuntime>.Unknown("No eligible Pod endpoint"))
        { Serving = Label(metadata, WorkloadLabels.Serving) == "true" };
    }

    private bool TemplateDrifted(V1PodSpec spec, WorkloadMember member)
    {
        // Compare only managed fields, allowing API defaults and unrelated injected sidecars.
        var desired = PodBuilder.Build(target, member, new("", "")).Spec!;
        var tls = spec.Volumes?.FirstOrDefault(v => v.Name == "tls");
        var expectedTls = desired.Volumes!.FirstOrDefault(v => v.Name == "tls");
        if ((tls != null) != (expectedTls != null) || tls?.Secret?.SecretName != expectedTls?.Secret?.SecretName)
            return true;
        foreach (var expected in desired.Containers!)
        {
            var actual = spec.Containers.FirstOrDefault(c => c.Name == expected.Name);
            if (actual == null || (actual.Ports?.Count ?? 0) != expected.Ports!.Count ||
                expected.Ports.Any(port => !actual.Ports!.Any(p => p.Name == port.Name &&
                    p.ContainerPort == port.ContainerPort && (p.Protocol ?? "TCP") == port.Protocol))) return true;
            var mount = actual.VolumeMounts?.FirstOrDefault(m => m.Name == "tls");
            var expectedMount = expected.VolumeMounts?.FirstOrDefault(m => m.Name == "tls");
            if (mount?.MountPath != expectedMount?.MountPath || mount?.ReadOnlyProperty != expectedMount?.ReadOnly ||
                mount?.SubPath != null || mount?.SubPathExpr != null) return true;
            if (!SameResources(actual.Resources?.Limits, expected.Resources?.Limits) ||
                !SameResources(EffectiveRequests(actual.Resources?.Requests, actual.Resources?.Limits),
                    EffectiveRequests(expected.Resources?.Requests, expected.Resources?.Limits))) return true;
        }
        return false;
    }

    // The API defaults each omitted request independently from its corresponding limit.
    private static IDictionary<string, ResourceQuantity>? EffectiveRequests(
        IDictionary<string, ResourceQuantity>? requests, IDictionary<string, ResourceQuantity>? limits)
    {
        if (limits is not { Count: > 0 }) return requests;
        var effective = new Dictionary<string, ResourceQuantity>(limits);
        if (requests != null)
            foreach (var (key, value) in requests) effective[key] = value;
        return effective;
    }

    private static bool SameResources(IDictionary<string, ResourceQuantity>? actual, IDictionary<string, ResourceQuantity>? desired) =>
        (actual?.Count ?? 0) == (desired?.Count ?? 0) &&
        (desired == null || desired.All(pair => actual!.TryGetValue(pair.Key, out var value) &&
            value.ToDecimal() == pair.Value.ToDecimal()));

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
