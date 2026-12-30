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

namespace ValkeyCube.Api.V1alpha1;

public static class ValkeyAclPolicy
{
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

    private static readonly string[] ForbiddenAclPrefixes =
    [
        "+@all", "+@admin", "+@dangerous", "+@module", "+@slow", "+@connection",
        "+acl", "+config", "+cluster", "+sentinel",
        "+module", "+shutdown", "+debug", "+replicaof",
        "+slaveof", "+failover", "+migrate", "+psync",
        "+sync", "+replconf", "+bgsave", "+bgrewriteaof",
        "+save", "+flushall", "+flushdb", "+swapdb",
        "+monitor", "+slowlog", "+commandlog",
        "+client|list", "+client|unblock", "+client|no-evict",
        "+client|kill", "+client|pause", "+client|unpause",
        "allcommands", "clearselectors", "resetpass", "nopass", "reset", "on", "off"
    ];

    public static string? GetValidationError(ValkeyUserSpec spec)
    {
        if (string.IsNullOrWhiteSpace(spec.Username) || spec.Username.Length > 64 ||
            spec.Username.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not ('.' or '_' or '-')))
            return "spec.username must contain 1 to 64 ASCII letters, digits, dots, underscores or hyphens.";

        if (ReservedUsernames.Contains(spec.Username) ||
            spec.Username.StartsWith("valkey-cube-", StringComparison.OrdinalIgnoreCase))
            return $"spec.username '{spec.Username}' is reserved for operator internal identities.";

        if (spec.AclRules is not { Count: >= 1 and <= 64 })
            return "spec.aclRules must contain 1 to 64 explicit ACL rules.";

        foreach (var rule in spec.AclRules)
        {
            if (string.IsNullOrEmpty(rule) || rule.Any(c => char.IsControl(c) || char.IsWhiteSpace(c) ||
                c is '(' or ')' or '"' or '\'' or '\\'))
                return "spec.aclRules must contain non-empty tokens without control characters, whitespace, parentheses, quotes or backslashes.";

            if (rule[0] is '>' or '<' or '#' or '!')
                return "spec.aclRules must not embed inline passwords or hashes. Use spec.passwordSecretRef.";

            // Safe CLIENT subcommands such as +client|setname are allowed.
            if (rule.Equals("+client", StringComparison.OrdinalIgnoreCase))
                return "spec.aclRules must not grant unrestricted CLIENT access.";

            foreach (var prefix in ForbiddenAclPrefixes)
            {
                if (rule.StartsWith(prefix, StringComparison.OrdinalIgnoreCase) &&
                    (rule.Length == prefix.Length || rule[prefix.Length] == '|'))
                    return $"spec.aclRules token '{rule}' is forbidden for application ValkeyUser accounts.";
            }
        }

        return null;
    }
}
