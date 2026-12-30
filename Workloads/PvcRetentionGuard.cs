using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Meta;
using ValkeyCube.Api.V1alpha1;

namespace ValkeyCube.Workloads;

public enum PvcCleanupReason { Scaled, Replaced, Deleted }
public enum PvcCleanupResult { Retained, Deleted, AlreadyGone, UidMismatch }

public static class PvcRetentionGuard
{
    public static async Task<PvcCleanupResult> DeletePvcIfPolicyAllowsAsync(IKubeClient client, string ns,
        string pvcName, string expectedPvcUid, ValkeyPvcRetentionPolicy policy, PvcCleanupReason reason, CancellationToken ct)
    {
        var action = reason switch
        {
            PvcCleanupReason.Scaled => policy.WhenScaled,
            PvcCleanupReason.Replaced => policy.WhenReplaced,
            PvcCleanupReason.Deleted => policy.WhenDeleted,
            _ => throw new ArgumentOutOfRangeException(nameof(reason))
        };
        if (action != ValkeyRetentionPolicies.Delete) return PvcCleanupResult.Retained;
        ArgumentException.ThrowIfNullOrWhiteSpace(expectedPvcUid);
        var claim = new V1PersistentVolumeClaim { Metadata = new() { Name = pvcName, NamespaceProperty = ns } };
        try
        {
            await client.DeleteAsync(claim, new DeleteOptions { PreconditionsUid = expectedPvcUid }, ct);
            return PvcCleanupResult.Deleted;
        }
        catch (Exception ex) when (KubeErrorHelper.IsNotFound(ex)) { return PvcCleanupResult.AlreadyGone; }
        catch (Exception ex) when (KubeErrorHelper.IsConflict(ex)) { return PvcCleanupResult.UidMismatch; }
    }
}
