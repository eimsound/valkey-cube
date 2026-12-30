using System.Text.Json.Nodes;
using ControllerRuntime.Client;
using KubeMachinery.Apply;
using KubeMachinery.ManagedFields;
using KubeMachinery.Meta;
using KubeMachinery.StructuredMergeDiff;
using KubeMachinery.Schema;

namespace ValkeyCube.Workloads;

public enum EcosystemProjectionStatus { CrdNotInstalled, Applied, Disabled, Deleted, ForeignOwner }

public sealed class EcosystemProjector(IKubeClient client, IRestMapper? restMapper)
{
    public static readonly GroupVersionKind Certificate = new("cert-manager.io", "v1", "Certificate");
    public static readonly GroupVersionKind ServiceMonitor = new("monitoring.coreos.com", "v1", "ServiceMonitor");

    public async Task<EcosystemProjectionStatus> ProjectCertificateAsync(WorkloadTarget target, CancellationToken ct,
        string clusterDomain = "cluster.local")
    {
        if (restMapper == null || await restMapper.TryMapAsync(Certificate, ct) == null)
            return EcosystemProjectionStatus.CrdNotInstalled;
        if (!target.Tls.Enabled || target.Tls.IssuerRef is not { } issuer) return EcosystemProjectionStatus.Disabled;
        var names = target.Names;
        var dns = new JsonArray();
        foreach (var service in ServiceBuilder.Build(target))
        {
            if (service.Name == names.Metrics) continue;
            var host = $"{service.Name}.{target.Namespace}.svc";
            dns.Add((JsonNode?)JsonValue.Create(service.Name));
            dns.Add((JsonNode?)JsonValue.Create(host));
            dns.Add((JsonNode?)JsonValue.Create($"{host}.{clusterDomain}"));
            if (service.Spec!.ClusterIP == "None") dns.Add((JsonNode?)JsonValue.Create($"*.{host}.{clusterDomain}"));
        }
        var spec = new JsonObject
        {
            ["secretName"] = target.TlsSecret,
            ["issuerRef"] = new JsonObject { ["name"] = issuer.Name, ["kind"] = issuer.Kind, ["group"] = issuer.Group },
            ["dnsNames"] = dns,
            ["ipAddresses"] = new JsonArray("127.0.0.1"),
            ["usages"] = new JsonArray("digital signature", "key encipherment", "server auth", "client auth")
        };
        return await ApplyAsync(target, Certificate, names.Certificate, WorkloadLabels.Common(target), spec, ct);
    }

    public async Task<EcosystemProjectionStatus> ProjectServiceMonitorAsync(WorkloadTarget target, CancellationToken ct)
    {
        if (restMapper == null || await restMapper.TryMapAsync(ServiceMonitor, ct) == null)
            return EcosystemProjectionStatus.CrdNotInstalled;
        var name = target.Names.ServiceMonitor;
        if (!target.Metrics.Enabled || target.Metrics.ServiceMonitor is not { Enabled: true } monitor)
        {
            try
            {
                var existing = await client.GetAsync(new(target.Namespace, name), new UnstructuredObject { GroupVersionKind = ServiceMonitor }, ct);
                if (!OwnedBy(existing, target))
                    return EcosystemProjectionStatus.ForeignOwner;
                ArgumentException.ThrowIfNullOrWhiteSpace(existing.Metadata.Uid);
                await client.DeleteAsync(existing, new DeleteOptions { PreconditionsUid = existing.Metadata.Uid }, ct);
                return EcosystemProjectionStatus.Deleted;
            }
            catch (Exception ex) when (KubeErrorHelper.IsNotFound(ex)) { return EcosystemProjectionStatus.Disabled; }
        }
        var selector = WorkloadLabels.Selector(target);
        selector[WorkloadLabels.Component] = "metrics";
        var spec = new JsonObject
        {
            ["selector"] = new JsonObject { ["matchLabels"] = Labels(selector) },
            ["endpoints"] = new JsonArray(new JsonObject
            {
                ["port"] = "metrics",
                ["interval"] = monitor.Interval,
                ["scrapeTimeout"] = monitor.ScrapeTimeout
            })
        };
        return await ApplyAsync(target, ServiceMonitor, name, WorkloadLabels.Common(target, monitor.AdditionalLabels), spec, ct);
    }

    private static bool OwnedBy(UnstructuredObject resource, WorkloadTarget target) =>
        resource.Metadata.OwnerReferences?.Any(r => r.Controller == true && r.Uid == target.Uid &&
            r.Kind == target.Names.Kind && r.Name == target.Names.Name) == true;

    private static JsonObject Labels(Dictionary<string, string> labels)
    {
        var result = new JsonObject();
        foreach (var (key, value) in labels) result[key] = value;
        return result;
    }

    private async Task<EcosystemProjectionStatus> ApplyAsync(WorkloadTarget target, GroupVersionKind gvk, string name,
        Dictionary<string, string> labels, JsonObject spec, CancellationToken ct)
    {
        var owner = target.Owner();
        var resource = new UnstructuredObject(new JsonObject
        {
            ["apiVersion"] = gvk.ApiVersion,
            ["kind"] = gvk.Kind,
            ["metadata"] = new JsonObject
            {
                ["name"] = name,
                ["namespace"] = target.Namespace,
                ["labels"] = Labels(labels),
                ["ownerReferences"] = new JsonArray(new JsonObject
                {
                    ["apiVersion"] = owner.ApiVersion,
                    ["kind"] = owner.Kind,
                    ["name"] = owner.Name,
                    ["uid"] = owner.Uid,
                    ["controller"] = true,
                    ["blockOwnerDeletion"] = true
                })
            },
            ["spec"] = spec
        });
        try
        {
            var existing = await client.GetAsync(new(target.Namespace, name), new UnstructuredObject { GroupVersionKind = gvk }, ct);
            if (!OwnedBy(existing, target)) return EcosystemProjectionStatus.ForeignOwner;
            var owned = ManagedFieldsExtractor.ExtractInto(existing, ParseableType.Deduced, target.FieldManager, new UnstructuredObject());
            owned.Name = name;
            owned.Namespace = target.Namespace;
            if (JsonNode.DeepEquals(owned.Content, resource.Content)) return EcosystemProjectionStatus.Applied;
        }
        catch (Exception ex) when (KubeErrorHelper.IsNotFound(ex)) { }
        await client.ApplyAsync(ApplyConfiguration.FromUnstructured(resource), new ApplyOptions { FieldManager = target.FieldManager }, ct);
        return EcosystemProjectionStatus.Applied;
    }
}
