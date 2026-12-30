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

var options = new OperatorCliOptions();
if (options.Parse(args, Environment.GetEnvironmentVariable("VALKEY_TOOL_IMAGE"), Console.Out, Console.Error) is int exitCode)
{
    Environment.ExitCode = exitCode;
    return;
}

var webhookServerOptions = new WebhookServerOptions
{
    Port = options.WebhookPort,
    EnableHttp2 = options.EnableHttp2,
    CertName = options.WebhookCertName,
    ClientCAName = options.WebhookClientCAName,
    DrainDelay = options.WebhookDrainDelay,
    KeyName = options.WebhookCertKey
};
if (!string.IsNullOrWhiteSpace(options.WebhookCertPath))
{
    webhookServerOptions.CertDir = options.WebhookCertPath;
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
        BindAddress = options.MetricsAddr,
        SecureServing = options.SecureMetrics,
        EnableAuthenticationAndAuthorization = options.SecureMetrics,
        EnableHttp2 = options.EnableHttp2,
        CertDir = options.MetricsCertPath,
        CertName = options.MetricsCertName,
        KeyName = options.MetricsCertKey
    },
    HealthProbeBindAddress = options.ProbeAddr,
    LoggerFactory = loggerFactory,
    LeaderElection = options.EnableLeaderElection
        ? new LeaderElectionOptions
        {
            Enabled = true,
            LeaseName = "valkey-cube.valkey-cube.io",
            LeaseNamespace = options.LeaderElectionNamespace ?? string.Empty
        }
        : null,
    WebhookServerOptions = webhookServerOptions
};

// Leave time for workload shutdown after the webhook drain window.
var shutdownBudget = options.WebhookDrainDelay + TimeSpan.FromSeconds(15);
if (options.WebhookDrainDelay > TimeSpan.Zero && shutdownBudget > managerOptions.GracefulShutdownTimeout)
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
    mgr.GetEventRecorderFor("valkeybackup-controller"), operatorMetrics,
    toolImage: options.ToolImage, ttlSecondsAfterFinished: options.BackupJobTtlSeconds)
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
    mgr.GetEventRecorderFor("valkeyrestore-controller"), operatorMetrics, toolImage: options.ToolImage)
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
