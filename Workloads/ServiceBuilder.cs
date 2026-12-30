using KubeMachinery.Apply.Builtins.Core.V1;

namespace ValkeyCube.Workloads;

public static class ServiceBuilder
{
    public const int MetricsPort = 9121;
    public static IEnumerable<ServiceApplyConfiguration> Build(WorkloadTarget target)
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
        if (!names.IsCluster) clients[WorkloadLabels.Role] = "primary";
        yield return Service(names.Client, clients);
        var read = WorkloadLabels.Selector(target);
        if ((target.Cluster?.ReadReplicas ?? target.Sentinel!.ReadReplicas) > 0)
            read[WorkloadLabels.Tier] = "reader";
        else read[WorkloadLabels.Role] = "replica";
        yield return Service(names.Read, read);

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
