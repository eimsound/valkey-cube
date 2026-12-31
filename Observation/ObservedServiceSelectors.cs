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

    internal HashSet<(string Name, string Uid, string Address)> ClientEndpoints { get; } = [];
    private readonly HashSet<(string? Uid, string Address)> advertised = [];
    private bool uncertainClient;

    internal bool PublishesClient(ObservedMember member, bool exclusive) =>
        ClientMatches && member.PodUid != null && member.PodAddress != null &&
        ClientEndpoints.Contains((member.Name, member.PodUid, member.PodAddress)) &&
        (!exclusive || !uncertainClient && ClientEndpoints.Count == 1);

    internal bool Withdrawn(ObservedMember member, IEnumerable<ObservedMember> inventory)
    {
        if (member.PodUid == null || member.PodAddress == null) return false;
        foreach (var (uid, address) in advertised)
        {
            if (uid == member.PodUid) return false;
            if (address == member.PodAddress && (uid == null || !inventory.Any(m =>
                m.PodUid == uid && m.PodAddress == address && m.PodPresence == ObjectPresence.Present && !m.PodTerminating)))
                return false;
        }
        return true;
    }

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
        var entry = await Service(target.Names.Client);
        HashSet<(string, string, string)> ready = [];
        var selectors = new ObservedServiceSelectors(Matches(entry, client.Spec!.Selector!),
            Matches(read, ServiceBuilder.ReadSelector(target, MemberRole.Reader)) ? MemberRole.Reader :
            Matches(read, ServiceBuilder.ReadSelector(target, MemberRole.Replica)) ? MemberRole.Replica : null)
        { ReadyReadEndpoints = ready };

        async Task Collect(string name, V1Service? service, bool isClient)
        {
            var slices = await reader.ListAsync<V1EndpointSlice>(new()
            {
                Namespace = target.Namespace,
                LabelSelectorObject = new() { MatchLabels = new Dictionary<string, string> { ["kubernetes.io/service-name"] = name } }
            }, ct);
            foreach (var slice in slices)
            {
                bool owned = service?.Metadata.Uid is { Length: > 0 } uid && slice.Metadata.DeletionTimestamp == null &&
                    slice.Metadata.OwnerReferences?.Any(o => o.Kind == "Service" && o.Uid == uid) == true &&
                    slice.Ports?.Any(p => p.Name == "valkey" && p.Port == ValkeyConfigRenderer.DataPort && p.Protocol is null or "TCP") == true;
                foreach (var endpoint in slice.Endpoints ?? [])
                {
                    var pod = endpoint.TargetRef;
                    bool verified = owned && endpoint.Conditions is { Ready: true, Terminating: not true, Serving: not false } &&
                        pod is { Kind: "Pod", Uid.Length: > 0 } && pod.NamespaceProperty == target.Namespace;
                    foreach (var address in endpoint.Addresses ?? [])
                    {
                        var ip = IPAddress.TryParse(address, out var parsed) ? parsed.ToString() : null;
                        selectors.advertised.Add((pod?.Uid, ip ?? address));
                        if (verified && ip != null)
                            (isClient ? selectors.ClientEndpoints : ready).Add((pod!.Name, pod.Uid, ip));
                        else if (isClient && (endpoint.Conditions?.Ready != false || endpoint.Conditions.Serving == true))
                            selectors.uncertainClient = true;
                    }
                }
            }
        }
        await Collect(target.Names.Read, read, false);
        await Collect(target.Names.Client, entry, true);
        return selectors;
    }
}
