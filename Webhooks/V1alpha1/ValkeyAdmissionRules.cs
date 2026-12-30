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
using ValkeyCube.Api.V1alpha1;

namespace ValkeyCube.Webhooks.V1alpha1;

internal static class ValkeyAdmissionRules
{
    private const int MaxDnsLabelLength = 63;
    private const int MaxClusterMemberSuffixLength = 15; // e.g. "-vkc-s999-999" / "-vkc-peers"
    private const int MaxSentinelMemberSuffixLength = 16; // e.g. "-vks-sent-999"

    private static readonly HashSet<string> ReservedUsernames = new(StringComparer.OrdinalIgnoreCase)
    {
        "default",
        "operator",
        "admin",
        "replication",
        "repl",
        "sentinel",
        "sentinel-user",
        "sentinel-peer",
        "exporter",
        "backup",
        "restore",
        "recovery",
        "probe"
    };

    private static readonly HashSet<string> RedisRepositories = new(StringComparer.OrdinalIgnoreCase)
    {
        "redis", "redis-stack", "redis-stack-server", "redis-server"
    };

    private static readonly string[] ForbiddenAclPrefixes =
    [
        "+@all", "+@admin", "+@dangerous", "+@module", "+@slow",
        "+acl", "+config", "+cluster", "+sentinel",
        "+module", "+shutdown", "+debug", "+replicaof",
        "+slaveof", "+failover", "+migrate", "+psync",
        "+sync", "+replconf", "+bgsave", "+bgrewriteaof",
        "+save", "+flushall", "+flushdb", "+swapdb",
        "+client|kill", "+client|pause", "+client|unpause",
        "allcommands", "clearselectors", "resetpass", "nopass", "reset", "on", "off"
    ];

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

            if (!ValkeyConfigSchema.TryGetDataRule(key, out _))
            {
                throw new InvalidOperationException(
                    $"{fieldPath}['{key}'] is not in the allow-listed Valkey 9.2+ configuration schema.");
            }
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

    /// <summary>
    /// Validates that under balanced primary spread across Z failure domains, losing any single
    /// failure domain still leaves a strict majority of voting primaries: P - ceil(P/Z) >= floor(P/2) + 1.
    /// </summary>
    public static void ValidateClusterZoneQuorum(int shards, int replicasPerShard, ValkeyPlacementSpec? placement)
    {
        if (placement is null || !placement.StrictZoneQuorum || placement.PreferredZones is null || placement.PreferredZones.Count == 0)
        {
            return;
        }

        var distinctZones = new HashSet<string>(StringComparer.Ordinal);
        foreach (var zone in placement.PreferredZones)
        {
            if (string.IsNullOrWhiteSpace(zone) || !distinctZones.Add(zone))
            {
                throw new InvalidOperationException("spec.placement.preferredZones must contain distinct, non-blank zones.");
            }
        }

        var zones = placement.PreferredZones.Count;
        var maxPrimariesInOneZone = (shards + zones - 1) / zones;
        var survivingPrimaries = shards - maxPrimariesInOneZone;
        var requiredMajority = (shards / 2) + 1;

        if (survivingPrimaries < requiredMajority)
        {
            throw new InvalidOperationException(
                $"spec.shards ({shards}) across {zones} preferredZones violates strictZoneQuorum: losing one zone leaves {survivingPrimaries} primaries, below required majority {requiredMajority}.");
        }

        if (replicasPerShard < 1)
        {
            throw new InvalidOperationException(
                "strictZoneQuorum requires at least 1 core replica per shard in a distinct zone.");
        }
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
        if (string.IsNullOrWhiteSpace(spec.Username))
        {
            throw new InvalidOperationException("spec.username must not be empty.");
        }

        if (ReservedUsernames.Contains(spec.Username) ||
            spec.Username.StartsWith("valkey-cube-", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException(
                $"spec.username '{spec.Username}' is reserved for operator internal identities.");
        }

        if (spec.AclRules is null || spec.AclRules.Count == 0)
        {
            throw new InvalidOperationException("spec.aclRules must contain at least one explicit ACL rule.");
        }

        foreach (var rawRule in spec.AclRules)
        {
            if (string.IsNullOrWhiteSpace(rawRule) || ValkeyConfigSchema.ContainsControlCharacters(rawRule))
            {
                throw new InvalidOperationException("spec.aclRules must not contain empty values or control characters.");
            }

            if (rawRule.Any(c => char.IsWhiteSpace(c) || c is '(' or ')' or '"' or '\'' or '\\'))
            {
                throw new InvalidOperationException(
                    "spec.aclRules tokens must not contain whitespace, parentheses, quotes or backslashes.");
            }

            // Block the whole command grant while allowing safe subcommands such as +client|setname.
            if (rawRule.Equals("+client", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException("spec.aclRules must not grant unrestricted CLIENT access.");
            }

            if (rawRule.StartsWith('>') || rawRule.StartsWith('<') || rawRule.StartsWith('#') || rawRule.StartsWith('!'))
            {
                throw new InvalidOperationException(
                    $"spec.aclRules must not embed inline passwords or hashes ('{rawRule}'); use spec.passwordSecretRef.");
            }

            foreach (var forbidden in ForbiddenAclPrefixes)
            {
                if (rawRule.Equals(forbidden, StringComparison.OrdinalIgnoreCase) ||
                    (forbidden.StartsWith('+') && !forbidden.StartsWith("+@", StringComparison.Ordinal) &&
                     rawRule.StartsWith(forbidden + "|", StringComparison.OrdinalIgnoreCase)))
                {
                    throw new InvalidOperationException(
                        $"spec.aclRules token '{rawRule}' is forbidden for application ValkeyUser accounts.");
                }
            }
        }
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
