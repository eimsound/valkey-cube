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
*/using System.Globalization;
using ControllerRuntime;
using ControllerRuntime.Healthz;
using ControllerRuntime.LeaderElection;
using ControllerRuntime.Manager;
using ControllerRuntime.Metrics;
using ControllerRuntime.Webhook;
using KubeMachinery.Schema;
using Microsoft.Extensions.Logging;
using ValkeyV1alpha1 = ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Execution;
using ValkeyCube.Metrics;
using ValkeyCube.Observation;
using ValkeyV1alpha1Webhooks = ValkeyCube.Webhooks.V1alpha1;
// +kubebuilder:scaffold:imports

OperatorJsonContext.Initialize();

string metricsAddr = "0";
bool secureMetrics = true;
bool enableHttp2 = false;
string? metricsCertPath = null;
string metricsCertName = "tls.crt";
string metricsCertKey = "tls.key";
string probeAddr = ":8081";
bool enableLeaderElection = false;
string? leaderElectionNamespace = null;
int webhookPort = 9443;
string? webhookCertPath = null;
string webhookCertName = "tls.crt";
string webhookCertKey = "tls.key";
string? webhookClientCAName = null;
var webhookDrainDelay = TimeSpan.Zero;

if (args is ["--help" or "-h"])
{
    PrintUsage();
    return;
}

for (var i = 0; i < args.Length; i++)
{
    var arg = args[i];
    if (TryReadFlag(args, ref i, "--metrics-bind-address", out var metricsVal))
    {
        metricsAddr = metricsVal;
    }
    else if (arg is "--metrics-secure" || arg.Equals("--metrics-secure=true", StringComparison.OrdinalIgnoreCase))
    {
        secureMetrics = true;
    }
    else if (arg.Equals("--metrics-secure=false", StringComparison.OrdinalIgnoreCase))
    {
        secureMetrics = false;
    }
    else if (arg is "--enable-http2" || arg.Equals("--enable-http2=true", StringComparison.OrdinalIgnoreCase))
    {
        enableHttp2 = true;
    }
    else if (arg.Equals("--enable-http2=false", StringComparison.OrdinalIgnoreCase))
    {
        enableHttp2 = false;
    }
    else if (TryReadFlag(args, ref i, "--metrics-cert-path", out var metricsCertPathVal, allowEmpty: true))
    {
        metricsCertPath = string.IsNullOrWhiteSpace(metricsCertPathVal) ? null : metricsCertPathVal;
    }
    else if (TryReadFlag(args, ref i, "--metrics-cert-name", out var metricsCertNameVal))
    {
        metricsCertName = metricsCertNameVal;
    }
    else if (TryReadFlag(args, ref i, "--metrics-cert-key", out var metricsCertKeyVal))
    {
        metricsCertKey = metricsCertKeyVal;
    }
    else if (TryReadFlag(args, ref i, "--health-probe-bind-address", out var probeVal))
    {
        probeAddr = probeVal;
    }
    else if (arg is "--leader-elect" || arg.Equals("--leader-elect=true", StringComparison.OrdinalIgnoreCase))
    {
        enableLeaderElection = true;
    }
    else if (arg.Equals("--leader-elect=false", StringComparison.OrdinalIgnoreCase))
    {
        enableLeaderElection = false;
    }
    else if (TryReadFlag(args, ref i, "--leader-election-namespace", out var leNsVal, allowEmpty: true))
    {
        leaderElectionNamespace = string.IsNullOrWhiteSpace(leNsVal) ? null : leNsVal;
    }
    else if (TryReadFlag(args, ref i, "--webhook-port", out var webhookPortVal)
        && int.TryParse(webhookPortVal, out var parsedWebhookPort)
        && parsedWebhookPort is -1 or (>= 1 and <= 65535))
    {
        webhookPort = parsedWebhookPort;
    }
    else if (TryReadFlag(args, ref i, "--webhook-cert-path", out var certPathVal, allowEmpty: true))
    {
        webhookCertPath = string.IsNullOrWhiteSpace(certPathVal) ? null : certPathVal;
    }
    else if (TryReadFlag(args, ref i, "--webhook-cert-name", out var certNameVal))
    {
        webhookCertName = certNameVal;
    }
    else if (TryReadFlag(args, ref i, "--webhook-cert-key", out var certKeyVal))
    {
        webhookCertKey = certKeyVal;
    }
    else if (TryReadFlag(args, ref i, "--webhook-client-ca-name", out var clientCAName))
    {
        webhookClientCAName = clientCAName;
    }
    else if (TryReadFlag(args, ref i, "--webhook-drain-delay", out var delay)
        && TryParseDrainDelay(delay, out var parsedDelay))
    {
        webhookDrainDelay = parsedDelay;
    }
    else
    {
        Console.Error.WriteLine($"Unknown option or invalid/missing value: {arg}. Use --help for supported options.");
        Environment.ExitCode = 2;
        return;
    }
}

var webhookServerOptions = new WebhookServerOptions
{
    Port = webhookPort,
    EnableHttp2 = enableHttp2,
    CertName = webhookCertName,
    ClientCAName = webhookClientCAName,
    DrainDelay = webhookDrainDelay,
    KeyName = webhookCertKey
};
if (!string.IsNullOrWhiteSpace(webhookCertPath))
{
    webhookServerOptions.CertDir = webhookCertPath;
}

using var loggerFactory = LoggerFactory.Create(builder =>
{
    builder.AddConsole();
    builder.SetMinimumLevel(LogLevel.Information);
});
var setupLogger = loggerFactory.CreateLogger("Setup");

var scheme = Scheme.CreateDefault();
ValkeyV1alpha1.GroupVersionInfo.AddToScheme(scheme);
// +kubebuilder:scaffold:scheme
var managerOptions = new ManagerOptions
{
    Scheme = scheme,
    MetricsServerOptions = new MetricsServerOptions
    {
        BindAddress = metricsAddr,
        SecureServing = secureMetrics,
        EnableAuthenticationAndAuthorization = secureMetrics,
        EnableHttp2 = enableHttp2,
        CertDir = metricsCertPath,
        CertName = metricsCertName,
        KeyName = metricsCertKey
    },
    HealthProbeBindAddress = probeAddr,
    LoggerFactory = loggerFactory,
    LeaderElection = enableLeaderElection
        ? new LeaderElectionOptions
        {
            Enabled = true,
            LeaseName = "valkey-cube.valkey-cube.io",
            LeaseNamespace = leaderElectionNamespace ?? string.Empty
        }
        : null,
    WebhookServerOptions = webhookServerOptions
};

// Leave time for workload shutdown after the webhook drain window.
var shutdownBudget = webhookDrainDelay + TimeSpan.FromSeconds(15);
if (webhookDrainDelay > TimeSpan.Zero && shutdownBudget > managerOptions.GracefulShutdownTimeout)
{
    managerOptions.GracefulShutdownTimeout = shutdownBudget;
}

MetricsRegistry.Default.AddMeter(ValkeyOperatorMetrics.MeterName);
await using var mgr = Ctrl.NewManager(Ctrl.GetConfig(), managerOptions);

var stateMachine = new OperationStateMachine(mgr.Client);
using var nodeProbe = new LiveValkeyNodeProbe();
var executionTransport = new LiveValkeyExecutionTransport(mgr.ApiReader);
var executor = new TransitionExecutor(stateMachine, executionTransport);
var coordinator = new PeripheralOperationCoordinator(executor);
var artifacts = new LiveBackupArtifactStore(mgr.ApiReader);
using var operatorMetrics = new ValkeyOperatorMetrics();

new ValkeyClusterReconciler(
    mgr.Client,
    mgr.Scheme,
    mgr.LoggerFactory.CreateLogger<ValkeyClusterReconciler>(),
    mgr.ApiReader, stateMachine, executor, nodeProbe, mgr.RestMapper,
    mgr.GetEventRecorderFor("valkeycluster-controller"), operatorMetrics)
    .SetupWithManager(mgr);
new ValkeySentinelReconciler(
    mgr.Client,
    mgr.Scheme,
    mgr.LoggerFactory.CreateLogger<ValkeySentinelReconciler>(),
    mgr.ApiReader, stateMachine, executor, nodeProbe, mgr.RestMapper,
    mgr.GetEventRecorderFor("valkeysentinel-controller"), operatorMetrics)
    .SetupWithManager(mgr);
new ValkeyUserReconciler(
    mgr.Client,
    mgr.Scheme,
    mgr.LoggerFactory.CreateLogger<ValkeyUserReconciler>(),
    mgr.ApiReader, coordinator, nodeProbe,
    mgr.GetEventRecorderFor("valkeyuser-controller"), operatorMetrics)
    .SetupWithManager(mgr);
new ValkeyBackupReconciler(
    mgr.Client,
    mgr.Scheme,
    mgr.LoggerFactory.CreateLogger<ValkeyBackupReconciler>(),
    mgr.ApiReader, coordinator, nodeProbe, mgr.RestMapper, artifacts,
    mgr.GetEventRecorderFor("valkeybackup-controller"), operatorMetrics)
    .SetupWithManager(mgr);
new ValkeyScheduledBackupReconciler(
    mgr.Client,
    mgr.Scheme,
    mgr.LoggerFactory.CreateLogger<ValkeyScheduledBackupReconciler>(),
    mgr.ApiReader,
    mgr.GetEventRecorderFor("valkeyscheduledbackup-controller"), operatorMetrics)
    .SetupWithManager(mgr);
new ValkeyRestoreReconciler(
    mgr.Client,
    mgr.Scheme,
    mgr.LoggerFactory.CreateLogger<ValkeyRestoreReconciler>(),
    mgr.ApiReader, coordinator, nodeProbe, artifacts,
    mgr.GetEventRecorderFor("valkeyrestore-controller"), operatorMetrics)
    .SetupWithManager(mgr);
// +kubebuilder:scaffold:builder
ValkeyV1alpha1Webhooks.ValkeyClusterWebhook.SetupWebhookWithManager(mgr);
ValkeyV1alpha1Webhooks.ValkeySentinelWebhook.SetupWebhookWithManager(mgr);
ValkeyV1alpha1Webhooks.ValkeyUserWebhook.SetupWebhookWithManager(mgr);
// +kubebuilder:scaffold:webhooks

mgr.AddHealthzCheck("healthz", HealthzChecks.Ping);
mgr.AddReadyzCheck("readyz", HealthzChecks.Ping);
if (mgr.WebhookServer.HasHandlers)
{
    mgr.AddReadyzCheck("webhook", mgr.WebhookServer.StartedChecker());
}

using var signalHandler = Ctrl.SetupSignalHandler();

setupLogger.LogInformation("Starting manager");
await mgr.StartAsync(signalHandler.Token);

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

static void PrintUsage()
{
    Console.WriteLine("""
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
          -h, --help                           Display this help message and exit.
        """);
}