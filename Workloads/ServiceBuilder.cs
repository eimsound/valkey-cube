using KubeMachinery.Apply.Builtins.Core.V1;

namespace ValkeyCube.Workloads;

public static class ServiceBuilder
{
    public const int MetricsPort = 9121;
    internal static Dictionary<string, string> ReadSelector(WorkloadTarget target, MemberRole role)
    {
        if (role is not (MemberRole.Reader or MemberRole.Replica)) throw new ArgumentOutOfRangeException(nameof(role));
        var selector = WorkloadLabels.Selector(target);
        selector[WorkloadLabels.Serving] = "true";
        if (role == MemberRole.Reader) selector[WorkloadLabels.Tier] = "reader";
        selector[WorkloadLabels.Role] = role.ToString().ToLowerInvariant();
        return selector;
    }

    public static IEnumerable<ServiceApplyConfiguration> Build(WorkloadTarget target, MemberRole readRole = MemberRole.Replica)
    {
        var names = target.Names;
        var data = WorkloadLabels.Selector(target);
        data[WorkloadLabels.Component] = "data";
        var peers = Service(names.Peers, data, headless: true);
        if (names.IsCluster)
        {
            const int bus = ValkeyConfigRenderer.ClusterBusPort;
            peers.Spec!.Ports!.Add(new() { Name = "cluster-bus", Port = bus, TargetPort = bus, Protocol = "TCP" });
        }
        yield return peers;
        var clients = new Dictionary<string, string>(data);
        clients[WorkloadLabels.Serving] = "true";
        if (!names.IsCluster) clients[WorkloadLabels.Role] = "primary";
        yield return Service(names.Client, clients);
        yield return Service(names.Read, ReadSelector(target, readRole));

        if (!names.IsCluster)
        {
            var voters = WorkloadLabels.Selector(target, MemberTier.Sentinel);
            yield return Service(names.SentinelPeers, voters, "sentinel", ValkeyConfigRenderer.SentinelPort, true);
            yield return Service(names.SentinelDiscovery, voters, "sentinel", ValkeyConfigRenderer.SentinelPort);
        }
        if (target.Metrics.Enabled)
            yield return Service(names.Metrics, WorkloadLabels.Selector(target), "metrics", MetricsPort, true);

        ServiceApplyConfiguration Service(string name, Dictionary<string, string> selector, string portName = "valkey",
            int port = ValkeyConfigRenderer.DataPort, bool headless = false)
        {
            var labels = WorkloadLabels.Common(target);
            if (port == MetricsPort) labels[WorkloadLabels.Component] = "metrics";
            return ServiceApplyConfiguration.Create(name, target.Namespace)
                .WithLabels(labels).WithOwnerReferences(target.Owner())
                .WithSpec(new()
                {
                    ClusterIP = headless ? "None" : null,
                    PublishNotReadyAddresses = headless ? true : null,
                    Selector = new(selector),
                    Ports = [new() { Name = portName, Port = port, TargetPort = port, Protocol = "TCP" }]
                });
        }
    }
}
