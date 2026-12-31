using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Meta;
using Microsoft.Extensions.Logging;
using ValkeyCube.Workloads;

namespace ValkeyCube.Controllers;

internal sealed partial class TopologyReconciler<T>
{
    private const string RotationToken = "operator-rotation-token";
    private const string Retiring = "operator-retirement-started-at-version";

    private sealed record RotationEvent(string Annotation, string Reason, string Message);

    private static readonly RotationEvent RotationStarted = new("pending-operator-rotation-start",
        "OperatorCredentialRotationStarted", "Both operator passwords are available");
    private static readonly RotationEvent RetirementPending = new("pending-operator-retirement",
        "OperatorCredentialRetirementPending", "Waiting for all members to remove the retired operator password");
    private static readonly RotationEvent RotationCompleted = new("pending-operator-rotation-completion",
        "OperatorCredentialRotationCompleted",
        "All members authenticated with the new password and confirmed the single-password ACL");
    private static readonly RotationEvent[] RotationEvents = [RotationStarted, RetirementPending, RotationCompleted];

    private Task StartRotationAsync(T resource, V1Secret secret, InternalCredentialBundle credentials, string token,
        CancellationToken ct)
    {
        // Keep rotation progress outside the projected file manager's SSA field set.
        var patch = new MergeFromPatch(secret, optimisticLock: true);
        foreach (var (key, value) in credentials.ToSecretData()) secret.Data[key] = value;
        secret.Metadata.Annotations ??= new Dictionary<string, string>();
        secret.Metadata.Annotations[WorkloadLabels.Prefix + RotationToken] = token;
        return CommitRotationAsync(resource, secret, patch, RotationStarted, ct);
    }

    private Task RetireSecondaryAsync(T resource, V1Secret secret, CancellationToken ct)
    {
        var patch = new MergeFromPatch(secret, optimisticLock: true);
        secret.Data.Remove(InternalCredentialBundle.SecondaryKey);
        secret.Metadata.Annotations ??= new Dictionary<string, string>();
        secret.Metadata.Annotations[WorkloadLabels.Prefix + Retiring] = secret.Metadata.ResourceVersion;
        return CommitRotationAsync(resource, secret, patch, RetirementPending, ct);
    }

    private Task CompleteRotationAsync(T resource, V1Secret secret, CancellationToken ct)
    {
        var patch = new MergeFromPatch(secret, optimisticLock: true);
        secret.Metadata.Annotations.Remove(WorkloadLabels.Prefix + Retiring);
        return CommitRotationAsync(resource, secret, patch, RotationCompleted, ct);
    }

    private async Task CommitRotationAsync(T resource, V1Secret secret, MergeFromPatch patch, RotationEvent transition,
        CancellationToken ct)
    {
        // Commit the event identity with the transition. A conflicting Secret write
        // must never publish completion for an observation that lost the race.
        bool retryPending = RotationEvents.Any(e => Annotation(secret, e.Annotation) != null);
        secret.Metadata.Annotations[WorkloadLabels.Prefix + transition.Annotation] = Guid.NewGuid().ToString("N");
        await client.PatchAsync(secret, patch, cancellationToken: ct);
        // Earlier events were already attempted this pass. Preserve delivery order.
        if (!retryPending) await DeliverRotationEventsAsync(resource, secret, ct);
    }

    private async Task DeliverRotationEventsAsync(T resource, V1Secret secret, CancellationToken ct)
    {
        // The shared recorder can aggregate or throttle even awaited events.
        // A named create acknowledges each transition independently across restarts.
        MergeFromPatch? ack = null;
        foreach (var transition in RotationEvents)
        {
            if (Annotation(secret, transition.Annotation) is not { } id) continue;
            var meta = resource.Metadata;
            var now = Now.UtcDateTime;
            var evt = new Corev1Event
            {
                ApiVersion = "v1",
                Kind = "Event",
                Metadata = new() { NamespaceProperty = meta.NamespaceProperty, Name = $"operator-rotation-{id}" },
                InvolvedObject = new()
                {
                    ApiVersion = resource.ApiVersion,
                    Kind = Kind,
                    NamespaceProperty = meta.NamespaceProperty,
                    Name = meta.Name,
                    Uid = meta.Uid,
                    ResourceVersion = meta.ResourceVersion
                },
                Source = new() { Component = Kind.ToLowerInvariant() + "-controller" },
                Type = "Normal",
                Reason = transition.Reason,
                Message = transition.Message,
                FirstTimestamp = now,
                LastTimestamp = now,
                Count = 1
            };
            try { await client.CreateAsync(evt, cancellationToken: ct); }
            catch (Exception e) when (KubeErrorHelper.IsAlreadyExists(e))
            {
                // The previous create succeeded but its response or acknowledgement was lost.
            }
            catch (Exception e) when (!ct.IsCancellationRequested)
            {
                // Retry in order on the next reconcile without delaying ACL convergence.
                logger?.LogWarning(e, "Failed to deliver {Reason} for {Kind} {Namespace}/{Name}. Will retry",
                    transition.Reason, Kind, meta.NamespaceProperty, meta.Name);
                break;
            }
            ack ??= new MergeFromPatch(secret, optimisticLock: true);
            secret.Metadata.Annotations.Remove(WorkloadLabels.Prefix + transition.Annotation);
        }
        if (ack != null) await client.PatchAsync(secret, ack, cancellationToken: ct);
    }
}
