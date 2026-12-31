using System.Net;
using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Meta;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

internal sealed record ObservedServiceSelectors(bool ClientMatches, MemberRole? ReadRole)
{
    internal IReadOnlySet<(string Name, string Uid, string Address)> ReadyReadEndpoints { get; init; } =
        new HashSet<(string, string, string)>();

    internal bool Match(MemberRole role) => ClientMatches && ReadRole == role;

    internal bool Publishes(ObservedMember member) =>
        member.PodUid != null && member.PodAddress != null &&
        ReadyReadEndpoints.Contains((member.Name, member.PodUid, member.PodAddress));

    internal static async Task<ObservedServiceSelectors> ReadAsync(IReader reader, WorkloadTarget target, CancellationToken ct)
    {
        async Task<V1Service?> Service(string name)
        {
            try { return await reader.GetAsync<V1Service>(new(target.Namespace, name), ct); }
            catch (Exception e) when (KubeErrorHelper.IsNotFound(e)) { return null; }
        }

        static bool Matches(V1Service? service, IDictionary<string, string> expected) =>
            service?.Spec?.Selector is { } actual && service.Metadata.DeletionTimestamp == null &&
            actual.Count == expected.Count && expected.All(pair => actual.TryGetValue(pair.Key, out var value) && value == pair.Value);

        var client = ServiceBuilder.Build(target).Single(s => s.Name == target.Names.Client);
        var read = await Service(target.Names.Read);
        var selectors = new ObservedServiceSelectors(Matches(await Service(target.Names.Client), client.Spec!.Selector!),
            Matches(read, ServiceBuilder.ReadSelector(target, MemberRole.Reader)) ? MemberRole.Reader :
            Matches(read, ServiceBuilder.ReadSelector(target, MemberRole.Replica)) ? MemberRole.Replica : null);
        if (selectors.ReadRole == null || read?.Metadata.Uid is not { Length: > 0 } serviceUid) return selectors;

        // A selector change and its EndpointSlices are published independently.
        // Reject stale slices after Service recreation and stale targets after Pod replacement.
        var slices = await reader.ListAsync<V1EndpointSlice>(new()
        {
            Namespace = target.Namespace,
            LabelSelectorObject = new() { MatchLabels = new Dictionary<string, string> { ["kubernetes.io/service-name"] = target.Names.Read } }
        }, ct);
        HashSet<(string, string, string)> ready = [];
        foreach (var slice in slices)
        {
            if (slice.Metadata.DeletionTimestamp != null ||
                slice.Metadata.OwnerReferences?.Any(o => o.Kind == "Service" && o.Uid == serviceUid) != true ||
                slice.Ports?.Any(p => p.Name == "valkey" && p.Port == ValkeyConfigRenderer.DataPort && p.Protocol is null or "TCP") != true)
                continue;
            foreach (var endpoint in slice.Endpoints ?? [])
            {
                if (endpoint.Conditions is not { Ready: true, Terminating: not true, Serving: not false } ||
                    endpoint.TargetRef is not { Kind: "Pod", Uid.Length: > 0 } pod || pod.NamespaceProperty != target.Namespace)
                    continue;
                foreach (var address in endpoint.Addresses ?? [])
                    if (IPAddress.TryParse(address, out var ip)) ready.Add((pod.Name, pod.Uid, ip.ToString()));
            }
        }
        return selectors with { ReadyReadEndpoints = ready };
    }
}
