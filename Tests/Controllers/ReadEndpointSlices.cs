using ControllerRuntime.Client;
using k8s.Models;
using ValkeyCube.Workloads;

namespace ValkeyCube.Tests.Controllers;

// Simulate one EndpointSlice controller pass independently of topology reconciliation.
internal static class ReadEndpointSlices
{
    internal static async Task Sync(InMemoryFakeClient client, string serviceName)
    {
        var service = (await client.ListAsync<V1Service>()).SingleOrDefault(s => s.Metadata.Name == serviceName);
        if (service == null) return;
        var name = serviceName + "-slice";
        var existing = (await client.ListAsync<V1EndpointSlice>()).SingleOrDefault(s => s.Metadata.Name == name);
        var slice = existing ?? new V1EndpointSlice
        {
            Metadata = new()
            {
                Name = name,
                NamespaceProperty = service.Metadata.NamespaceProperty,
                Labels = new Dictionary<string, string> { ["kubernetes.io/service-name"] = serviceName }
            },
            AddressType = "IPv4",
            Ports = [new() { Name = "valkey", Protocol = "TCP", Port = ValkeyConfigRenderer.DataPort }]
        };
        slice.Metadata.OwnerReferences = [new() { Kind = "Service", ApiVersion = "v1", Name = serviceName,
            Uid = service.Metadata.Uid, Controller = true }];
        var pods = await client.ListAsync<V1Pod>(new()
        {
            Namespace = service.Metadata.NamespaceProperty,
            LabelSelectorObject = new() { MatchLabels = service.Spec.Selector }
        });
        slice.Endpoints = pods.Where(p => p.Status?.PodIP != null && p.Metadata.DeletionTimestamp == null)
            .Select(p => new V1Endpoint
            {
                Addresses = [p.Status.PodIP],
                Conditions = new() { Ready = p.Status.Conditions.Any(c => c.Type == "Ready" && c.Status == "True") },
                TargetRef = new()
                {
                    Kind = "Pod",
                    NamespaceProperty = p.Metadata.NamespaceProperty,
                    Name = p.Metadata.Name,
                    Uid = p.Metadata.Uid
                }
            }).ToList();
        if (existing == null) await client.CreateAsync(slice);
        else await client.UpdateAsync(slice);
    }
}
