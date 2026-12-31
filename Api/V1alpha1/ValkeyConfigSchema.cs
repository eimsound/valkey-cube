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

public enum ValkeyConfigMergeKind
{
    DynamicScalar,
    StaticScalar,
    AdditiveWithReset,
    ForbiddenRuntimeState
}

public sealed record ValkeyConfigDirectiveRule(
    string Name,
    ValkeyConfigMergeKind MergeKind,
    string DefaultValue92)
{
    internal string? AliasFor { get; init; }
    internal string CanonicalName => AliasFor ?? Name;
}

/// <summary>
/// Single source of truth for allowed Valkey 9.2+ server and Sentinel configuration directives,
/// their merge/reset behavior across --include overlays, and forbidden runtime-owned keys.
/// </summary>
public static class ValkeyConfigSchema
{
    private static readonly HashSet<string> ForbiddenDataKeys = new(StringComparer.OrdinalIgnoreCase)
    {
        "port", "tls-port", "bind", "protected-mode", "unixsocket",
        "daemonize", "pidfile", "include", "dir", "dbfilename",
        "appendonly", "appendfilename", "appenddirname", "appendfsync", "save",
        "replicaof", "slaveof", "replica-announce-ip", "replica-announce-port",
        "replica-priority", "cluster-enabled", "cluster-config-file",
        "cluster-allow-replica-migration", "cluster-preferred-endpoint-type",
        "cluster-announce-ip", "cluster-announce-ipv4", "cluster-announce-ipv6",
        "cluster-announce-port", "cluster-announce-tls-port", "cluster-announce-bus-port",
        "cluster-announce-hostname", "cluster-announce-human-nodename",
        "cluster-replica-no-failover", "cluster-replica-priority",
        "tls-cert-file", "tls-key-file", "tls-ca-cert-file", "tls-ca-cert-dir",
        "tls-client-cert-file", "tls-client-key-file", "tls-auth-clients",
        "tls-auth-clients-user", "tls-cluster", "tls-replication", "tls-auto-reload-interval",
        "aclfile", "user", "requirepass", "masterauth", "masteruser", "primaryauth", "primaryuser",
        "rename-command", "loadmodule", "enable-module-command", "sentinel"
    };

    private static readonly Dictionary<string, ValkeyConfigDirectiveRule> DataRules =
        new(StringComparer.OrdinalIgnoreCase)
        {
            ["maxmemory"] = new("maxmemory", ValkeyConfigMergeKind.DynamicScalar, "0"),
            ["maxmemory-policy"] = new("maxmemory-policy", ValkeyConfigMergeKind.DynamicScalar, "noeviction"),
            ["maxmemory-samples"] = new("maxmemory-samples", ValkeyConfigMergeKind.DynamicScalar, "5"),
            ["maxmemory-eviction-tenacity"] = new("maxmemory-eviction-tenacity", ValkeyConfigMergeKind.DynamicScalar, "10"),
            ["maxclients"] = new("maxclients", ValkeyConfigMergeKind.DynamicScalar, "10000"),
            ["timeout"] = new("timeout", ValkeyConfigMergeKind.DynamicScalar, "0"),
            ["tcp-keepalive"] = new("tcp-keepalive", ValkeyConfigMergeKind.DynamicScalar, "300"),
            ["hz"] = new("hz", ValkeyConfigMergeKind.DynamicScalar, "10"),
            ["io-threads"] = new("io-threads", ValkeyConfigMergeKind.DynamicScalar, "1"),
            ["activedefrag"] = new("activedefrag", ValkeyConfigMergeKind.DynamicScalar, "no"),
            ["active-defrag-ignore-bytes"] = new("active-defrag-ignore-bytes", ValkeyConfigMergeKind.DynamicScalar, "100mb"),
            ["active-defrag-threshold-lower"] = new("active-defrag-threshold-lower", ValkeyConfigMergeKind.DynamicScalar, "10"),
            ["active-defrag-threshold-upper"] = new("active-defrag-threshold-upper", ValkeyConfigMergeKind.DynamicScalar, "100"),
            ["lazyfree-lazy-eviction"] = new("lazyfree-lazy-eviction", ValkeyConfigMergeKind.DynamicScalar, "yes"),
            ["lazyfree-lazy-expire"] = new("lazyfree-lazy-expire", ValkeyConfigMergeKind.DynamicScalar, "yes"),
            ["lazyfree-lazy-server-del"] = new("lazyfree-lazy-server-del", ValkeyConfigMergeKind.DynamicScalar, "yes"),
            ["lazyfree-lazy-user-del"] = new("lazyfree-lazy-user-del", ValkeyConfigMergeKind.DynamicScalar, "yes"),
            ["lazyfree-lazy-user-flush"] = new("lazyfree-lazy-user-flush", ValkeyConfigMergeKind.DynamicScalar, "yes"),
            ["hash-max-listpack-entries"] = new("hash-max-listpack-entries", ValkeyConfigMergeKind.DynamicScalar, "512"),
            ["hash-max-listpack-value"] = new("hash-max-listpack-value", ValkeyConfigMergeKind.DynamicScalar, "64"),
            ["list-max-listpack-size"] = new("list-max-listpack-size", ValkeyConfigMergeKind.DynamicScalar, "-2"),
            ["set-max-intset-entries"] = new("set-max-intset-entries", ValkeyConfigMergeKind.DynamicScalar, "512"),
            ["set-max-listpack-entries"] = new("set-max-listpack-entries", ValkeyConfigMergeKind.DynamicScalar, "128"),
            ["set-max-listpack-value"] = new("set-max-listpack-value", ValkeyConfigMergeKind.DynamicScalar, "64"),
            ["zset-max-listpack-entries"] = new("zset-max-listpack-entries", ValkeyConfigMergeKind.DynamicScalar, "128"),
            ["zset-max-listpack-value"] = new("zset-max-listpack-value", ValkeyConfigMergeKind.DynamicScalar, "64"),
            ["notify-keyspace-events"] = new("notify-keyspace-events", ValkeyConfigMergeKind.DynamicScalar, ""),
            ["commandlog-execution-slower-than"] = new("commandlog-execution-slower-than", ValkeyConfigMergeKind.DynamicScalar, "10000"),
            ["commandlog-slow-execution-max-len"] = new("commandlog-slow-execution-max-len", ValkeyConfigMergeKind.DynamicScalar, "128"),
            ["repl-backlog-size"] = new("repl-backlog-size", ValkeyConfigMergeKind.DynamicScalar, "10mb"),
            ["repl-backlog-ttl"] = new("repl-backlog-ttl", ValkeyConfigMergeKind.DynamicScalar, "3600"),
            ["repl-diskless-sync"] = new("repl-diskless-sync", ValkeyConfigMergeKind.DynamicScalar, "yes"),
            ["repl-diskless-sync-delay"] = new("repl-diskless-sync-delay", ValkeyConfigMergeKind.DynamicScalar, "5"),
            ["repl-timeout"] = new("repl-timeout", ValkeyConfigMergeKind.DynamicScalar, "60"),
            ["cluster-node-timeout"] = new("cluster-node-timeout", ValkeyConfigMergeKind.DynamicScalar, "15000"),
            ["cluster-manual-failover-timeout"] = new("cluster-manual-failover-timeout", ValkeyConfigMergeKind.DynamicScalar, "5000"),
            ["cluster-slot-migration-log-max-len"] = new("cluster-slot-migration-log-max-len", ValkeyConfigMergeKind.DynamicScalar, "1000"),
            ["loglevel"] = new("loglevel", ValkeyConfigMergeKind.DynamicScalar, "notice"),
            ["databases"] = new("databases", ValkeyConfigMergeKind.StaticScalar, "16"),
            ["aof-use-rdb-preamble"] = new("aof-use-rdb-preamble", ValkeyConfigMergeKind.DynamicScalar, "yes"),
            ["auto-aof-rewrite-percentage"] = new("auto-aof-rewrite-percentage", ValkeyConfigMergeKind.DynamicScalar, "100"),
            ["auto-aof-rewrite-min-size"] = new("auto-aof-rewrite-min-size", ValkeyConfigMergeKind.DynamicScalar, "64mb"),
        };

    static ValkeyConfigSchema()
    {
        AddAlias("slowlog-log-slower-than", "commandlog-execution-slower-than");
        AddAlias("slowlog-max-len", "commandlog-slow-execution-max-len");

        static void AddAlias(string alias, string name) =>
            DataRules.Add(alias, DataRules[name] with { Name = alias, AliasFor = name });
    }

    private static readonly Dictionary<string, ValkeyConfigDirectiveRule> SentinelRules =
        new(StringComparer.OrdinalIgnoreCase)
        {
            ["loglevel"] = new("loglevel", ValkeyConfigMergeKind.DynamicScalar, "notice"),
            ["sentinel deny-scripts-reconfig"] = new("sentinel deny-scripts-reconfig", ValkeyConfigMergeKind.StaticScalar, "yes"),
        };

    public static IReadOnlyDictionary<string, ValkeyConfigDirectiveRule> AllowedDataDirectives => DataRules;

    public static IReadOnlyDictionary<string, ValkeyConfigDirectiveRule> AllowedSentinelDirectives => SentinelRules;

    // Valkey may lower its nominal maxclients default to fit the process open-file limit.
    internal static bool ManageDataDirective(string key, IReadOnlyDictionary<string, string> configured) =>
        !key.Equals("maxclients", StringComparison.OrdinalIgnoreCase) || configured.ContainsKey(key);

    public static bool IsForbiddenDataDirective(string key) =>
        ForbiddenDataKeys.Contains(key) ||
        key.StartsWith("tls-", StringComparison.OrdinalIgnoreCase) ||
        key.StartsWith("sentinel ", StringComparison.OrdinalIgnoreCase);

    public static bool TryGetDataRule(string key, out ValkeyConfigDirectiveRule rule) =>
        DataRules.TryGetValue(key, out rule!);

    public static bool TryGetSentinelRule(string key, out ValkeyConfigDirectiveRule rule) =>
        SentinelRules.TryGetValue(key, out rule!);

    public static bool ContainsControlCharacters(string value)
    {
        foreach (var ch in value)
        {
            if (ch is '\r' or '\n' or '\0')
            {
                return true;
            }
        }

        return false;
    }
}
