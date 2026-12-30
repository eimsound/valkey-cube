using System.Net;
using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Meta;

namespace ValkeyCube.Workloads;

public enum EvictionResult { Evicted, AlreadyGone, UidMismatch, BlockedByPdb }

public static class EvictionHelper
{
    public static async Task<EvictionResult> EvictPodAsync(IKubeClient client, string ns, string podName,
        string expectedPodUid, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(expectedPodUid);
        var pod = new V1Pod { Metadata = new() { Name = podName, NamespaceProperty = ns } };
        var eviction = new V1Eviction
        {
            ApiVersion = "policy/v1",
            Kind = "Eviction",
            Metadata = new() { Name = podName, NamespaceProperty = ns },
            DeleteOptions = new() { Preconditions = new() { Uid = expectedPodUid } }
        };
        try
        {
            await client.SubResource("eviction").CreateAsync(pod, eviction, cancellationToken: ct);
            return EvictionResult.Evicted;
        }
        catch (Exception ex) when (KubeErrorHelper.IsNotFound(ex)) { return EvictionResult.AlreadyGone; }
        catch (Exception ex) when (KubeErrorHelper.GetStatusCode(ex) == HttpStatusCode.TooManyRequests) { return EvictionResult.BlockedByPdb; }
        catch (Exception ex) when (KubeErrorHelper.GetStatusCode(ex) is HttpStatusCode.Conflict or HttpStatusCode.UnprocessableEntity &&
            (ex.Message.Contains("uid", StringComparison.OrdinalIgnoreCase) || ex.Message.Contains("precondition", StringComparison.OrdinalIgnoreCase)))
        { return EvictionResult.UidMismatch; }
    }
}
