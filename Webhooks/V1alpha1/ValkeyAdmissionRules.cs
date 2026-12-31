/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

using System.Globalization;
using System.Text.Json;
using KubeMachinery.Schema;
using KubeMachinery.Serialization;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;

namespace ValkeyCube.Webhooks.V1alpha1;

internal static class ValkeyAdmissionRules
{
    private const int MaxDnsLabelLength = 63;
    private const int MaxClusterMemberSuffixLength = 15; // e.g. "-vkc-s999-999" / "-vkc-peers"
    private const int MaxSentinelMemberSuffixLength = 16; // e.g. "-vks-sent-999"

    private static readonly HashSet<string> RedisRepositories = new(StringComparer.OrdinalIgnoreCase)
    {
        "redis", "redis-stack", "redis-stack-server", "redis-server"
    };

    // Older objects may predate a validation rule. Adding or removing a finalizer
    // must still work, but cannot be used to bypass validation of spec or label changes.
    public static bool IsFinalizerUpdate<TSpec>(CustomResource<TSpec> previous, CustomResource<TSpec> next)
        where TSpec : new()
    {
        var before = previous.Metadata;
        var after = next.Metadata;
        if ((before.Finalizers ?? []).SequenceEqual(after.Finalizers ?? []) || before.Name != after.Name ||
            (before.Labels?.Count ?? 0) != (after.Labels?.Count ?? 0) ||
            before.Labels?.Any(pair => after.Labels?.Contains(pair) != true) == true) return false;

        static JsonElement Spec(TSpec spec) => JsonSerializer.SerializeToElement(
            spec, KubeJsonSerializer.GetTypeInfo<TSpec>());
        return JsonElement.DeepEquals(Spec(previous.Spec), Spec(next.Spec));
    }

    public static void ValidateClusterNameBudget(string? name, bool isCluster)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            throw new InvalidOperationException("metadata.name must be non-empty.");
        }

        var maxBase = MaxDnsLabelLength - (isCluster ? MaxClusterMemberSuffixLength : MaxSentinelMemberSuffixLength);
        if (name.Length > maxBase)
        {
            throw new InvalidOperationException(
                $"metadata.name '{name}' length ({name.Length}) exceeds maximum {maxBase} characters required to keep generated Pod and headless Service DNS labels within 63 characters.");
        }

        if (!char.IsAsciiLetterLower(name[0]) || name[^1] == '-' ||
            name.Any(c => !char.IsAsciiLetterLower(c) && !char.IsAsciiDigit(c) && c != '-'))
        {
            throw new InvalidOperationException("metadata.name must be an RFC 1035 DNS label starting with a lowercase letter.");
        }
    }

    public static void ValidateValkey92Image(string? image, string fieldPath)
    {
        if (string.IsNullOrEmpty(image) || image.Any(char.IsWhiteSpace))
        {
            throw new InvalidOperationException($"{fieldPath} must not be empty or contain whitespace.");
        }

        var withoutDigest = image.Split('@')[0];
        var lastSlash = withoutDigest.LastIndexOf('/');
        var lastColon = withoutDigest.LastIndexOf(':');
        var repoPart = lastColon > lastSlash ? withoutDigest[..lastColon] : withoutDigest;
        var tagPart = lastColon > lastSlash ? withoutDigest[(lastColon + 1)..] : null;

        var repoName = lastSlash >= 0 ? repoPart[(lastSlash + 1)..] : repoPart;
        if (RedisRepositories.Contains(repoName))
        {
            throw new InvalidOperationException(
                $"{fieldPath} references '{image}'; valkey-cube targets Valkey 9.2+ exclusively and does not support Redis images.");
        }

        if (string.IsNullOrWhiteSpace(tagPart))
        {
            return;
        }

        if (!TryParseLeadingSemver(tagPart, out var major, out var minor))
        {
            return;
        }

        if (major < 9 || (major == 9 && minor.HasValue && minor.Value < 2))
        {
            throw new InvalidOperationException(
                $"{fieldPath} tag '{tagPart}' is below the minimum supported Valkey 9.2+ version.");
        }
    }

    public static void ValidateTlsSpec(ValkeyTlsSpec? tls, string fieldPath)
    {
        tls ??= new ValkeyTlsSpec();
        if (!tls.Enabled)
        {
            return;
        }

        if (string.IsNullOrWhiteSpace(tls.SecretName) && tls.IssuerRef is null)
        {
            throw new InvalidOperationException(
                $"{fieldPath}: when TLS is enabled, either secretName (existing TLS Secret) or issuerRef (cert-manager) must be set.");
        }

        if (tls.IssuerRef is not null && string.IsNullOrWhiteSpace(tls.IssuerRef.Name))
        {
            throw new InvalidOperationException($"{fieldPath}.issuerRef.name must not be empty.");
        }
    }

    public static void ValidateDestination(ValkeyBackupDestinationSpec destination)
    {
        if (destination.S3 != null && destination.VolumeSnapshot != null)
            throw new InvalidOperationException("s3 and volumeSnapshot are mutually exclusive.");
        ValidateSpool(destination.Spool);
    }

    public static void ValidateSpool(ValkeyBackupSpoolSpec? spool)
    {
        if (spool == null) return;
        try { Workloads.Jobs.BackupJobBuilder.ParseKubernetesQuantityBytes(spool.SizeLimit); }
        catch (Exception e) when (e is FormatException or OverflowException or ArgumentException)
        {
            throw new InvalidOperationException("spool.sizeLimit must be a positive Int64 byte quantity.", e);
        }
    }

    public static void ValidateQuantity(string? quantity, string field)
    {
        try
        {
            if (!string.IsNullOrWhiteSpace(quantity) && quantity.Trim() == quantity &&
                new k8s.Models.ResourceQuantity(quantity).ToDecimal() > 0) return;
        }
        catch (Exception e) when (e is FormatException or OverflowException or ArgumentException)
        {
            throw new InvalidOperationException($"{field} must be a positive Kubernetes quantity.", e);
        }
        throw new InvalidOperationException($"{field} must be a positive Kubernetes quantity.");
    }

    public static void ValidateWorkloadLabels(IDictionary<string, string>? metadata, ValkeyPodSpec? pod,
        ValkeyMetricsSpec? metrics, ValkeyPodSpec? sentinelPod = null)
    {
        static void Check(IDictionary<string, string>? labels, string fieldPath)
        {
            if (labels?.Keys.FirstOrDefault(WorkloadLabels.IsReserved) is { } key)
                throw new InvalidOperationException($"{fieldPath}['{key}'] uses the reserved {WorkloadLabels.Prefix} prefix.");
        }

        foreach (var resources in new[] { pod?.Resources, sentinelPod?.Resources, metrics?.Resources })
            foreach (var entry in (resources?.Requests ?? []).Concat(resources?.Limits ?? []))
                ValidateQuantity(entry.Value, $"resources.{entry.Key}");
        if (metrics?.ServiceMonitor is { } monitor)
            foreach (var duration in new[] { monitor.Interval, monitor.ScrapeTimeout })
                if (!System.Text.RegularExpressions.Regex.IsMatch(duration,
                    @"\A(?=.*[1-9])(?:[0-9]+y)?(?:[0-9]+w)?(?:[0-9]+d)?(?:[0-9]+h)?(?:[0-9]+m)?(?:[0-9]+s)?(?:[0-9]+ms)?\z",
                    System.Text.RegularExpressions.RegexOptions.CultureInvariant, TimeSpan.FromMilliseconds(100)))
                    throw new InvalidOperationException("Invalid serviceMonitor interval or scrapeTimeout.");
        Check(pod?.PodAnnotations, "spec.pod.podAnnotations");
        Check(sentinelPod?.PodAnnotations, "spec.sentinelPod.podAnnotations");
        foreach (var labels in new[] { pod?.PodLabels, sentinelPod?.PodLabels })
            if (labels?.Keys.Any(WorkloadLabels.IsManagedAppLabel) == true)
                throw new InvalidOperationException("podLabels cannot override managed app.kubernetes.io labels.");
        Check(metadata, "metadata.labels");
        Check(pod?.PodLabels, "spec.pod.podLabels");
        Check(sentinelPod?.PodLabels, "spec.sentinelPod.podLabels");
        Check(metrics?.ServiceMonitor?.AdditionalLabels, "spec.metrics.serviceMonitor.additionalLabels");
    }

    public static void ValidatePersistenceUpdate(ValkeyPersistenceSpec? previous, ValkeyPersistenceSpec? next)
    {
        if ((previous ?? new()).AppendOnly != (next ?? new()).AppendOnly)
            throw new InvalidOperationException("spec.persistence.appendOnly is immutable after creation.");
    }

    public static void ValidatePersistenceSpec(ValkeyPersistenceSpec? persistence)
    {
        if (persistence?.SaveSchedules is null)
        {
            return;
        }

        for (var i = 0; i < persistence.SaveSchedules.Count; i++)
        {
            var entry = persistence.SaveSchedules[i];
            if (!IsValidSaveSchedule(entry))
            {
                throw new InvalidOperationException(
                    $"spec.persistence.saveSchedules[{i}] ('{entry}') must match '<seconds> <changes>' with positive integers.");
            }
        }
    }

    public static void ValidateDataConfig(Dictionary<string, string>? config, string fieldPath)
    {
        if (config is null)
        {
            return;
        }

        var seen = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (key, value) in config)
        {
            if (string.IsNullOrWhiteSpace(key) || ValkeyConfigSchema.ContainsControlCharacters(key))
            {
                throw new InvalidOperationException($"{fieldPath}: configuration key must be non-empty without control characters.");
            }

            if (value is null || ValkeyConfigSchema.ContainsControlCharacters(value))
            {
                throw new InvalidOperationException($"{fieldPath}['{key}']: value must not be null or contain control characters.");
            }

            if (ValkeyConfigSchema.IsForbiddenDataDirective(key))
            {
                throw new InvalidOperationException(
                    $"{fieldPath}['{key}'] is operator-managed runtime state and cannot be overridden in spec.config.");
            }

            if (!ValkeyConfigSchema.TryGetDataRule(key, out var rule))
            {
                throw new InvalidOperationException(
                    $"{fieldPath}['{key}'] is not in the allow-listed Valkey 9.2+ configuration schema.");
            }

            var canonical = rule.CanonicalName;
            if (!seen.TryAdd(canonical, key))
                throw new InvalidOperationException($"{fieldPath}: '{key}' and '{seen[canonical]}' specify the same directive.");
        }
    }

    public static void ValidateSentinelConfig(Dictionary<string, string>? config, string fieldPath)
    {
        if (config is null)
        {
            return;
        }

        foreach (var (key, value) in config)
        {
            if (string.IsNullOrWhiteSpace(key) || ValkeyConfigSchema.ContainsControlCharacters(key))
            {
                throw new InvalidOperationException($"{fieldPath}: configuration key must be non-empty without control characters.");
            }

            if (value is null || ValkeyConfigSchema.ContainsControlCharacters(value))
            {
                throw new InvalidOperationException($"{fieldPath}['{key}']: value must not be null or contain control characters.");
            }

            if (!ValkeyConfigSchema.TryGetSentinelRule(key, out _))
            {
                throw new InvalidOperationException(
                    $"{fieldPath}['{key}'] is not in the allow-listed Valkey 9.2+ Sentinel configuration schema.");
            }
        }
    }

    public static void ValidatePlacement(ValkeyPlacementSpec? placement, int? shards = null)
    {
        // With no preferences, the planner checks actual failure domains.
        if (placement?.PreferredZones is not { } zones) return;
        if (zones.Any(string.IsNullOrWhiteSpace) || zones.Distinct(StringComparer.Ordinal).Count() != zones.Count)
            throw new InvalidOperationException("spec.placement.preferredZones must contain distinct, non-blank zones.");
        if (!placement.StrictZoneQuorum) return;
        if (zones.Count < 3)
            throw new InvalidOperationException("strictZoneQuorum requires at least three preferredZones when specified.");
        if (shards is int count && !ShardAutoscalingPlanner.ZoneSafe(count, zones.Count))
            throw new InvalidOperationException(
                $"spec.shards ({count}) across {zones.Count} preferredZones violates strictZoneQuorum: losing one zone leaves no majority.");
    }

    public static void ValidateRetentionNoEscalationDuringOperation(
        ValkeyPvcRetentionPolicy? oldPolicy,
        ValkeyPvcRetentionPolicy? newPolicy,
        ValkeyOperationRecord? activeOperation,
        string fieldPath)
    {
        if (newPolicy is null || !IsOperationActive(activeOperation))
        {
            return;
        }

        if (EscalatedToDelete(oldPolicy?.WhenScaled, newPolicy.WhenScaled) ||
            EscalatedToDelete(oldPolicy?.WhenDeleted, newPolicy.WhenDeleted) ||
            EscalatedToDelete(oldPolicy?.WhenReplaced, newPolicy.WhenReplaced))
        {
            throw new InvalidOperationException(
                $"{fieldPath}: cannot escalate PVC retention policy from Retain to Delete while operation '{activeOperation?.Id}' ({activeOperation?.Phase}) is active.");
        }
    }

    public static void ValidateUserSpec(ValkeyUserSpec spec)
    {
        if (ValkeyAclPolicy.GetValidationError(spec) is { } error)
            throw new InvalidOperationException(error);
    }

    private static bool IsOperationActive(ValkeyOperationRecord? op) =>
        op is not null &&
        op.Phase is not (null or ValkeyOperationPhases.Succeeded or ValkeyOperationPhases.Failed);

    private static bool EscalatedToDelete(string? oldVal, string? newVal) =>
        oldVal is null or ValkeyRetentionPolicies.Retain &&
        string.Equals(newVal, ValkeyRetentionPolicies.Delete, StringComparison.Ordinal);

    private static bool TryParseLeadingSemver(string tag, out int major, out int? minor)
    {
        major = 0;
        minor = null;
        var span = tag.AsSpan();
        if (span.Length > 0 && span[0] is 'v' or 'V')
        {
            span = span[1..];
        }

        var majorLen = 0;
        while (majorLen < span.Length && char.IsAsciiDigit(span[majorLen]))
        {
            majorLen++;
        }

        if (majorLen == 0 || !int.TryParse(span[..majorLen], NumberStyles.None, CultureInfo.InvariantCulture, out major))
        {
            return false;
        }

        var rest = span[majorLen..];
        if (rest.Length == 0 || rest[0] is '-' or '_')
        {
            return true;
        }

        if (rest[0] != '.')
        {
            return false;
        }

        rest = rest[1..];
        var minorLen = 0;
        while (minorLen < rest.Length && char.IsAsciiDigit(rest[minorLen]))
        {
            minorLen++;
        }

        if (minorLen == 0 || !int.TryParse(rest[..minorLen], NumberStyles.None, CultureInfo.InvariantCulture, out var parsedMinor))
        {
            return false;
        }

        minor = parsedMinor;
        return true;
    }

    private static bool IsValidSaveSchedule(string entry)
    {
        var space = entry.IndexOf(' ');
        if (space <= 0 || space != entry.LastIndexOf(' '))
        {
            return false;
        }

        return int.TryParse(entry.AsSpan(0, space), NumberStyles.None, CultureInfo.InvariantCulture, out var seconds) &&
               seconds > 0 &&
               int.TryParse(entry.AsSpan(space + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var changes) &&
               changes > 0;
    }
}
