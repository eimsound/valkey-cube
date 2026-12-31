using System.Security.Cryptography;
using System.Text;
using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Meta;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Workloads;

namespace ValkeyCube.Observation;

internal static class KubernetesTime
{
    internal static DateTimeOffset Utc(DateTime value) => value.Kind == DateTimeKind.Unspecified
        ? new(DateTime.SpecifyKind(value, DateTimeKind.Utc)) : new(value.ToUniversalTime());
}

internal sealed record AclUserSelection(IReadOnlyDictionary<string, ValkeyUser> Winners,
    IReadOnlyList<ApplicationUser> Applications, IReadOnlyList<ObservedUser> Observed)
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    internal static string? Rejection(ValkeyUser user, WorkloadTarget target)
    {
        if (!string.IsNullOrWhiteSpace(user.Status?.TargetUid) && user.Status.TargetUid != target.Uid)
            return "TargetUidMismatch";
        return ValkeyAclPolicy.GetValidationError(user.Spec!) == null ? null : "InvalidAclPolicy";
    }

    internal static string Hash(string input) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(input)));

    // Keep the per-user status revision independent of changes to siblings.
    internal string Revision(string targetUid, ApplicationUser app)
    {
        var spec = app.Spec;
        // Status is readable without Secret access. Use the API revision, never
        // an offline verifier for the application password.
        var source = Observed.First(u => u.Username == spec.Username && u.PasswordAvailable);
        return Hash(FormattableString.Invariant(
            $"{targetUid}\n{source.UserUid}\n{source.Generation}\n{spec.Username}\n{spec.Enabled}\n{spec.DisconnectOnRevoke}\n{string.Join('\n', spec.AclRules)}\n{source.SecretName}\n{source.SecretResourceVersion}"));
    }

    // The checkpoint must survive our own Secret projection and user status writes.
    // Include winner identity and disconnect policy even when rendered permissions are identical.
    internal string RequestId(WorkloadTarget target, InternalCredentialBundle credentials)
    {
        var input = new StringBuilder().Append(target.Namespace).Append('\n').Append(target.Names.Kind)
            .Append('\n').Append(target.Uid).Append('\n').Append(target.Metrics.Enabled);
        foreach (var entry in credentials.ToSecretData().OrderBy(e => e.Key, StringComparer.Ordinal))
            input.Append('\n').Append(entry.Key).Append(':').Append(Convert.ToHexStringLower(SHA256.HashData(entry.Value)));
        foreach (var app in Applications.OrderBy(a => a.Spec.Username, StringComparer.Ordinal))
            input.Append('\n').Append(Winners[app.Spec.Username].Metadata.Uid).Append(':').Append(Revision(target.Uid, app));
        return Hash(input.ToString());
    }

    private static string? Password(V1Secret? secret, string key)
    {
        if (secret?.Data?.TryGetValue(key, out var bytes) != true || bytes is not { Length: > 0 }) return null;
        try { return StrictUtf8.GetString(bytes); }
        catch (DecoderFallbackException) { return null; }
    }

    internal static async Task<AclUserSelection> ReadAsync(IReader reader, WorkloadTarget target, CancellationToken ct)
    {
        var resources = await reader.ListAsync<ValkeyUser>(new() { Namespace = target.Namespace }, ct);
        var winners = new Dictionary<string, ValkeyUser>(StringComparer.Ordinal);
        var applications = new List<ApplicationUser>();
        var observed = new List<ObservedUser>();
        var secrets = new Dictionary<string, V1Secret?>(StringComparer.Ordinal);
        foreach (var user in resources.Where(u => u.Metadata.DeletionTimestamp == null &&
            u.Spec?.TargetRef?.Kind == target.Names.Kind && u.Spec.TargetRef.Name == target.Names.Name)
            .OrderBy(u => u.Metadata.CreationTimestamp is { } at ? KubernetesTime.Utc(at) : DateTimeOffset.MaxValue)
            .ThenBy(u => u.Metadata.Name, StringComparer.Ordinal))
        {
            var spec = user.Spec!;
            var reference = spec.PasswordSecretRef;
            V1Secret? secret = null;
            string? password = null;
            // Elect before reading passwords. A missing Secret must never transfer ownership.
            if (Rejection(user, target) == null && winners.TryAdd(spec.Username, user) &&
                !string.IsNullOrWhiteSpace(reference?.Name) && !string.IsNullOrWhiteSpace(reference.Key))
            {
                if (!secrets.TryGetValue(reference.Name, out secret))
                {
                    try { secret = await reader.GetAsync<V1Secret>(new(target.Namespace, reference.Name), ct); }
                    catch (Exception e) when (KubeErrorHelper.GetStatusCode(e) is System.Net.HttpStatusCode.Forbidden or System.Net.HttpStatusCode.NotFound) { }
                    secrets.Add(reference.Name, secret);
                }
                password = Password(secret, reference.Key);
            }
            observed.Add(new(spec.Username, reference?.Name ?? string.Empty, secret?.Metadata.ResourceVersion, password != null)
            {
                UserUid = user.Metadata.Uid,
                Generation = user.Metadata.Generation
            });
            if (password != null) applications.Add(new(spec, password));
        }
        return new(winners, applications, observed.AsReadOnly());
    }
}
