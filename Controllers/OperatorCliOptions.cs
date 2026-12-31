using System.Globalization;
using ValkeyCube.Workloads;

namespace ValkeyCube.Controllers;

internal sealed class OperatorCliOptions
{
    internal string MetricsAddr { get; private set; } = "0";
    internal bool SecureMetrics { get; private set; } = true;
    internal bool EnableHttp2 { get; private set; }
    internal string? MetricsCertPath { get; private set; }
    internal string MetricsCertName { get; private set; } = "tls.crt";
    internal string MetricsCertKey { get; private set; } = "tls.key";
    internal string ProbeAddr { get; private set; } = ":8081";
    internal bool EnableLeaderElection { get; private set; }
    internal string? LeaderElectionNamespace { get; private set; }
    internal int WebhookPort { get; private set; } = 9443;
    internal string? WebhookCertPath { get; private set; }
    internal string WebhookCertName { get; private set; } = "tls.crt";
    internal string WebhookCertKey { get; private set; } = "tls.key";
    internal string? WebhookClientCAName { get; private set; }
    internal TimeSpan WebhookDrainDelay { get; private set; } = TimeSpan.Zero;

    internal string ClusterDomain { get; private set; } = WorkloadNaming.DefaultClusterDomain;
    internal string? ToolImage { get; private set; }
    internal int? BackupJobTtlSeconds { get; private set; }

    // A non-null result exits before reading Kubernetes configuration.
    internal int? Parse(string[] args, string? environmentImage, TextWriter stdout, TextWriter stderr)
    {
        if (args is ["--help" or "-h"])
        {
            PrintUsage(stdout);
            return 0;
        }

        for (var i = 0; i < args.Length; i++)
        {
            var arg = args[i];
            if (TryReadFlag(args, ref i, "--metrics-bind-address", out var metricsVal))
            {
                MetricsAddr = metricsVal;
            }
            else if (arg is "--metrics-secure" || arg.Equals("--metrics-secure=true", StringComparison.OrdinalIgnoreCase))
            {
                SecureMetrics = true;
            }
            else if (arg.Equals("--metrics-secure=false", StringComparison.OrdinalIgnoreCase))
            {
                SecureMetrics = false;
            }
            else if (arg is "--enable-http2" || arg.Equals("--enable-http2=true", StringComparison.OrdinalIgnoreCase))
            {
                EnableHttp2 = true;
            }
            else if (arg.Equals("--enable-http2=false", StringComparison.OrdinalIgnoreCase))
            {
                EnableHttp2 = false;
            }
            else if (TryReadFlag(args, ref i, "--metrics-cert-path", out var metricsCertPathVal, allowEmpty: true))
            {
                MetricsCertPath = string.IsNullOrWhiteSpace(metricsCertPathVal) ? null : metricsCertPathVal;
            }
            else if (TryReadFlag(args, ref i, "--metrics-cert-name", out var metricsCertNameVal))
            {
                MetricsCertName = metricsCertNameVal;
            }
            else if (TryReadFlag(args, ref i, "--metrics-cert-key", out var metricsCertKeyVal))
            {
                MetricsCertKey = metricsCertKeyVal;
            }
            else if (TryReadFlag(args, ref i, "--health-probe-bind-address", out var probeVal))
            {
                ProbeAddr = probeVal;
            }
            else if (arg is "--leader-elect" || arg.Equals("--leader-elect=true", StringComparison.OrdinalIgnoreCase))
            {
                EnableLeaderElection = true;
            }
            else if (arg.Equals("--leader-elect=false", StringComparison.OrdinalIgnoreCase))
            {
                EnableLeaderElection = false;
            }
            else if (TryReadFlag(args, ref i, "--leader-election-namespace", out var leNsVal, allowEmpty: true))
            {
                LeaderElectionNamespace = string.IsNullOrWhiteSpace(leNsVal) ? null : leNsVal;
            }
            else if (TryReadFlag(args, ref i, "--webhook-port", out var webhookPortVal)
                && int.TryParse(webhookPortVal, out var parsedWebhookPort)
                && parsedWebhookPort is -1 or (>= 1 and <= 65535))
            {
                WebhookPort = parsedWebhookPort;
            }
            else if (TryReadFlag(args, ref i, "--webhook-cert-path", out var certPathVal, allowEmpty: true))
            {
                WebhookCertPath = string.IsNullOrWhiteSpace(certPathVal) ? null : certPathVal;
            }
            else if (TryReadFlag(args, ref i, "--webhook-cert-name", out var certNameVal))
            {
                WebhookCertName = certNameVal;
            }
            else if (TryReadFlag(args, ref i, "--webhook-cert-key", out var certKeyVal))
            {
                WebhookCertKey = certKeyVal;
            }
            else if (TryReadFlag(args, ref i, "--webhook-client-ca-name", out var clientCAName))
            {
                WebhookClientCAName = clientCAName;
            }
            else if (TryReadFlag(args, ref i, "--webhook-drain-delay", out var delay)
                && TryParseDrainDelay(delay, out var parsedDelay))
            {
                WebhookDrainDelay = parsedDelay;
            }
            else if (TryReadFlag(args, ref i, "--cluster-domain", out var domain) && WorkloadNaming.ValidClusterDomain(domain))
            {
                ClusterDomain = domain;
            }
            else if (TryReadFlag(args, ref i, "--valkey-tool-image", out var image) && !image.Any(char.IsWhiteSpace))
            {
                ToolImage = image;
            }
            else if (TryReadFlag(args, ref i, "--backup-job-ttl-seconds", out var ttl)
                && int.TryParse(ttl, NumberStyles.None, CultureInfo.InvariantCulture, out var seconds))
            {
                BackupJobTtlSeconds = seconds;
            }
            else
            {
                stderr.WriteLine($"Unknown option or invalid/missing value: {arg}. Use --help for supported options.");
                return 2;
            }
        }

        if (ToolImage == null && !string.IsNullOrWhiteSpace(environmentImage))
        {
            if (environmentImage.Any(char.IsWhiteSpace))
            {
                stderr.WriteLine("VALKEY_TOOL_IMAGE must not contain whitespace.");
                return 2;
            }
            ToolImage = environmentImage;
        }
        return null;
    }

    static bool TryReadFlag(string[] argv, ref int index, string flagName, out string value, bool allowEmpty = false)
    {
        var current = argv[index];
        if (current.StartsWith(flagName + "=", StringComparison.Ordinal))
        {
            value = current[(flagName.Length + 1)..];
            return allowEmpty || !string.IsNullOrWhiteSpace(value);
        }

        if (string.Equals(current, flagName, StringComparison.Ordinal) && index + 1 < argv.Length
            && (allowEmpty || !string.IsNullOrWhiteSpace(argv[index + 1]))
            && !argv[index + 1].StartsWith("--", StringComparison.Ordinal))
        {
            value = argv[++index];
            return true;
        }

        value = string.Empty;
        return false;
    }

    static bool TryParseDrainDelay(string value, out TimeSpan delay)
    {
        // Task.Delay must also accept the manager's shutdown budget.
        var maximum = TimeSpan.FromMilliseconds(uint.MaxValue - 1L) - TimeSpan.FromSeconds(15);
        delay = TimeSpan.Zero;
        if (value == "0") return true;
        if (value.Contains(':'))
        {
            return !value.StartsWith('-')
                && TimeSpan.TryParseExact(value, "c", CultureInfo.InvariantCulture, out delay)
                && delay >= TimeSpan.Zero && delay <= maximum;
        }

        var (suffixLength, millisecondsPerUnit) = value switch
        {
            [.., 'm', 's'] => (2, 1),
            [.., 's'] => (1, 1_000),
            [.., 'm'] => (1, 60_000),
            _ => (0, 0)
        };
        if (suffixLength == 0 || !uint.TryParse(value.AsSpan(..^suffixLength),
                NumberStyles.None, CultureInfo.InvariantCulture, out var amount))
        {
            return false;
        }

        var total = (long)amount * millisecondsPerUnit;
        if (total > maximum.TotalMilliseconds) return false;
        delay = TimeSpan.FromMilliseconds(total);
        return true;
    }

    static void PrintUsage(TextWriter stdout)
    {
        stdout.WriteLine($"""
        Usage: valkey-cube [options]

        Options:
          --metrics-bind-address <addr>        Metrics address (default "0" disables metrics).
          --metrics-secure[=true|false]        Serve metrics over HTTPS with authentication and authorization (default true).
          --enable-http2[=true|false]          If set, HTTP/2 will be enabled for the metrics and webhook servers (default false).
          --metrics-cert-path <dir>            Directory containing the metrics server TLS certificate.
          --metrics-cert-name <file>           Metrics server certificate file name (default "tls.crt").
          --metrics-cert-key <file>            Metrics server key file name (default "tls.key").
          --health-probe-bind-address <addr>   The address the probe endpoint binds to (default ":8081").
          --leader-elect[=true|false]          Enable leader election for controller manager.
          --leader-election-namespace <ns>     Namespace for the leader election Lease resource.
          --webhook-client-ca-name <file>      CA file in the webhook certificate directory for verifying client certificates.
          --webhook-drain-delay <duration>     Keep serving during shutdown (e.g. 500ms, 5s, 1m, 00:00:05, default 0).
          --webhook-port <port>                Webhook port (1..65535, default 9443; -1 disables).
          --webhook-cert-path <dir>            Directory containing the webhook server TLS certificate.
          --webhook-cert-name <file>           Webhook server certificate file name (default "tls.crt").
          --webhook-cert-key <file>            Webhook server key file name (default "tls.key").
          --cluster-domain <domain>            Kubernetes DNS domain (default "{WorkloadNaming.DefaultClusterDomain}").
          --valkey-tool-image <image>          Backup and restore image (default VALKEY_TOOL_IMAGE or built-in image).
          --backup-job-ttl-seconds <seconds>   Non-negative finished Job TTL (default unset).
          -h, --help                           Display this help message and exit.
        """);
    }
}
