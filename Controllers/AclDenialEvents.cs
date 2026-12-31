using k8s.Models;
using KubeMachinery.Meta;
using Microsoft.Extensions.Logging;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using ValkeyCube.Observation;

namespace ValkeyCube.Controllers;

public sealed partial class ValkeyUserReconciler
{
    // Deletion doesn't advance generation. Keep its identity separate even when
    // the last applied spec already disabled this account.
    private static string DenialVersion(ValkeyUser user) =>
        user.Status is { DenialVersion: { } version } status &&
        status.ObservedGeneration == user.Metadata.Generation &&
        status.DenialOnDelete == (user.Metadata.DeletionTimestamp != null)
            ? version : user.Metadata.ResourceVersion;

    private static void PrepareDenials(ValkeyUser user, ValkeyUserStatusApplyConfiguration status)
    {
        bool deleting = user.Metadata.DeletionTimestamp != null;
        var version = deleting || user.Spec!.Enabled == false ? DenialVersion(user) : null;
        if (status.DenialVersion == version) return;
        status.DenialVersion = version;
        status.DenialOnDelete = version == null ? null : deleting;
        status.DeniedMembers = null;
        // Pending observations retain their own version until delivered, even
        // if a disable is immediately followed by deletion or re-enablement.
    }

    private sealed record DenialEvidence(string Member, string SecretVersion, DateTime ConfirmedAt);

    private DenialEvidence[] Evidence(IEnumerable<ObservedMember> confirmed, string secretVersion) =>
        confirmed.Select(m => new DenialEvidence(m.Name, secretVersion,
            (m.Live!.AclObservedAt ?? Now).UtcDateTime)).ToArray();

    private List<ValkeyPendingDenialApplyConfiguration> EnqueueDenials(
        ValkeyUserStatusApplyConfiguration status, DenialEvidence[]? evidence)
    {
        List<ValkeyPendingDenialApplyConfiguration> added = [];
        if (status.DenialVersion is not { } version || evidence == null) return added;
        var known = (status.DeniedMembers ?? []).ToHashSet(StringComparer.Ordinal);
        foreach (var pending in status.PendingDenials ?? [])
            if (pending.UserVersion == version) known.Add(pending.Member!);
        foreach (var item in evidence)
            if (known.Add(item.Member))
                added.Add(new()
                {
                    Member = item.Member,
                    UserVersion = version,
                    AclSecretVersion = item.SecretVersion,
                    ConfirmedAt = item.ConfirmedAt
                });
        if (added.Count > 0) (status.PendingDenials ??= []).AddRange(added);
        if (status.PendingDenials is { Count: > ValkeyUserStatus.PendingLimit } queue)
        {
            var excess = queue.Count - ValkeyUserStatus.PendingLimit;
            queue.RemoveRange(0, excess);
            logger?.LogWarning("Dropped {Count} oldest pending ACL denial events at queue capacity", excess);
        }
        return added;
    }

    // Even awaited recorder calls can be aggregated or throttled. A named
    // create also covers a lost response or a crash before status acknowledgement.
    private async Task DeliverDenialsAsync(ValkeyUser user, ValkeyUserStatusApplyConfiguration status,
        IEnumerable<ValkeyPendingDenialApplyConfiguration> pending, CancellationToken ct)
    {
        var meta = user.Metadata;
        foreach (var item in pending)
        {
            var id = AclUserSelection.Hash($"{meta.Uid}\n{item.UserVersion}\n{item.Member}");
            var at = KubernetesTime.Utc(item.ConfirmedAt!.Value);
            var evt = new Corev1Event
            {
                ApiVersion = "v1",
                Kind = "Event",
                Metadata = new() { NamespaceProperty = meta.NamespaceProperty, Name = $"acl-denied-{id}" },
                InvolvedObject = new()
                {
                    ApiVersion = user.ApiVersion,
                    Kind = user.Kind,
                    NamespaceProperty = meta.NamespaceProperty,
                    Name = meta.Name,
                    Uid = meta.Uid,
                    ResourceVersion = item.UserVersion
                },
                Source = new() { Component = "valkeyuser-controller" },
                Type = "Normal",
                Reason = "AclAuthenticationDenied",
                Message = $"member={item.Member} confirmedAt={at:O} aclSecretVersion={item.AclSecretVersion} userVersion={item.UserVersion}",
                FirstTimestamp = at.UtcDateTime,
                LastTimestamp = at.UtcDateTime,
                Count = 1
            };
            try { await client.CreateAsync(evt, cancellationToken: ct); }
            catch (Exception e) when (KubeErrorHelper.IsAlreadyExists(e)) { }
            catch (Exception e) when (!ct.IsCancellationRequested)
            {
                logger?.LogWarning(e, "Will retry {Reason} for {Namespace}/{Name} on {Member}",
                    evt.Reason, meta.NamespaceProperty, meta.Name, item.Member);
                continue;
            }
            status.PendingDenials!.Remove(item);
            if (item.UserVersion == status.DenialVersion) (status.DeniedMembers ??= []).Add(item.Member!);
        }
        if (status.PendingDenials?.Count == 0) status.PendingDenials = null;
    }
}
