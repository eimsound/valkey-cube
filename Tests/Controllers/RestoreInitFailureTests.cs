using System.Text.Json;
using ControllerRuntime.Client;
using ControllerRuntime.Reconcile;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using ValkeyCube.Protocol;
using ValkeyCube.Storage.Tests;
using ValkeyCube.Tool;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Protocol.ValkeyToolContract;
using static ValkeyCube.Tests.Controllers.PeripheralFixture;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class RestoreInitFailureTests : IDisposable
{
    private readonly PeripheralFixture f = new(new()
    {
        Tls = new() { Enabled = false },
        Bootstrap = new() { RestoreName = "restore" }
    });

    public void Dispose() => f.Dispose();

    private async Task<IReconciler> Start(S3Stub? server = null)
    {
        var s3 = new ValkeyS3DestinationSpec { Bucket = "store" };
        var controller = f.Restore;
        if (server != null)
        {
            s3.Endpoint = server.Endpoint;
            s3.ForcePathStyle = true;
            s3.CredentialsSecretName = "s3";
            await f.Client.CreateAsync(new V1Secret
            {
                Metadata = Meta("s3"),
                Data = new Dictionary<string, byte[]>
                {
                    [S3AccessKeyIdSecretKey] = "access"u8.ToArray(),
                    [S3SecretAccessKeySecretKey] = "secret"u8.ToArray()
                }
            });
            controller = new ValkeyRestoreReconciler(f.Client, ((IKubeClient)f.Client).Scheme, null, f.Client,
                f.Coordinator, f.F, new LiveBackupArtifactStore(f.Client), f.F.Events, clock: f.Clock);
        }
        await f.Client.CreateAsync(new ValkeyRestore
        {
            Metadata = Meta("restore"),
            Spec = new()
            {
                TargetRef = Target(),
                ExternalSource = new() { S3 = s3, ManifestKey = "daily/" + BackupManifestFileName }
            }
        });
        await f.F.Start();
        await f.Run(controller, "restore", 4);
        return controller;
    }

    private async Task<V1Pod> Primary()
    {
        Assert.Equal("Staging", (await f.Read<ValkeyRestore>("restore")).Status!.Phase);
        return Assert.Single(await f.Client.ListAsync<V1Pod>(), pod =>
            pod.Metadata.Labels[WorkloadLabels.ShardId] == "0" &&
            pod.Spec.InitContainers?.Any(c => c.Name == SubcommandRestore) == true);
    }

    private async Task SetInit(V1Pod pod, V1ContainerState current, int restarts, V1ContainerState? last = null)
    {
        pod.Status = new()
        {
            InitContainerStatuses = [new() { Name = SubcommandRestore, State = current, LastState = last, RestartCount = restarts }]
        };
        await f.Client.Status().UpdateAsync(pod);
    }

    private static V1ContainerState Exit(ValkeyToolExitCode code, string? message = null) =>
        new() { Terminated = new() { ExitCode = (int)code, Message = message } };

    private async Task<string> AssertAborted(IReconciler controller, V1Pod pod, string reason)
    {
        Assert.Equal(ReconcileResult.Empty, await f.Run(controller, "restore"));
        var restore = await f.Read<ValkeyRestore>("restore");
        var status = restore.Status!;
        Assert.Equal("Failed", status.Phase);
        Assert.NotNull(status.CompletedAt);
        var condition = Assert.Single(status.Conditions!, c => c.Type == "Degraded");
        Assert.Equal("True", condition.Status);
        Assert.Equal(reason, condition.Reason);
        Assert.Contains(pod.Metadata.Name, condition.Message);
        var target = (await f.F.Cluster()).Status!;
        Assert.Equal("Failed", target.Operation!.Phase);
        Assert.Equal(condition.Message, target.Operation.Message);
        Assert.Null(target.CompletedRestoreUid);
        await f.Run(controller, "restore");
        Assert.Equal(restore.Metadata.ResourceVersion, (await f.Read<ValkeyRestore>("restore")).Metadata.ResourceVersion);
        Assert.Single(f.F.Events.Events, e => e.Reason == reason);
        return condition.Message;
    }

    [Fact]
    public async Task MissingRdbFromProjectedCommandFailsAtFirstCrashLoop()
    {
        await using var server = new S3Stub { ExpectedSessionToken = null };
        var manifest = await f.DownloadManifestAsync("ns", new(), "daily", null, default);
        server.Objects["/store/daily/" + BackupManifestFileName] =
            JsonSerializer.SerializeToUtf8Bytes(manifest.Manifest, ProtocolJsonContext.Default.BackupManifest);
        var controller = await Start(server);
        var pod = await Primary();
        var init = pod.Spec.InitContainers.Single(c => c.Name == SubcommandRestore);
        Assert.Equal("FallbackToLogsOnError", init.TerminationMessagePolicy);
        var args = init.Args.ToList();
        var dir = Directory.CreateTempSubdirectory();
        try
        {
            string credentials = Path.Combine(dir.FullName, "credentials");
            File.WriteAllText(credentials, "accessKeyId=access\nsecretAccessKey=secret\n");
            args[args.IndexOf(S3CredentialsFileFlag) + 1] = credentials;
            args[args.IndexOf(RdbPathFlag) + 1] = Path.Combine(dir.FullName, "spool.rdb");
            args[args.IndexOf(DataDirectoryFlag) + 1] = Path.Combine(dir.FullName, "data");
            using var stderr = new StringWriter();
            var code = await ValkeyToolCli.RunAsync(args.ToArray(), TextWriter.Null, stderr);
            Assert.Equal((int)ValkeyToolExitCode.RestoreObjectNotFound, code);
            await SetInit(pod, new() { Waiting = new() { Reason = "CrashLoopBackOff" } }, 1,
                Exit((ValkeyToolExitCode)code, stderr.ToString()));
            var message = await AssertAborted(controller, pod, "RestoreObjectNotFound");
            Assert.Contains("daily/0.rdb", message);
            Assert.Contains("404", message);
            Assert.Single(server.Reads, key => key == "/store/daily/0.rdb");
        }
        finally { dir.Delete(true); }
    }

    [Theory]
    [InlineData(ValkeyToolExitCode.Storage, false)]
    [InlineData(ValkeyToolExitCode.Timeout, true)]
    public async Task RetryLimitUsesRestartsAndSurvivesRepeatedObservations(ValkeyToolExitCode code, bool waiting)
    {
        var controller = await Start();
        var pod = await Primary();
        var stopped = Exit(code);
        var current = waiting ? new V1ContainerState { Waiting = new() { Reason = "CrashLoopBackOff" } } : stopped;
        var last = waiting ? stopped : null;
        await SetInit(pod, current, 2, last);
        await f.Run(controller, "restore", 4);
        pod = await Primary();
        Assert.Null((await f.Read<ValkeyRestore>("restore")).Status!.CompletedAt);
        await SetInit(pod, current, 3, last);
        var message = await AssertAborted(controller, pod, "RestoreInitRetriesExhausted");
        Assert.Contains(code.ToString(), message);
        Assert.Contains("3 restarts", message);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SuccessfulOrRunningAttemptSupersedesPreviousFailure(bool running)
    {
        var controller = await Start();
        var pod = await Primary();
        await SetInit(pod, running ? new() { Running = new() } : Exit(ValkeyToolExitCode.Success), 4,
            Exit(ValkeyToolExitCode.Storage));
        await f.Run(controller, "restore");
        Assert.Equal("Staging", (await f.Read<ValkeyRestore>("restore")).Status!.Phase);
    }

    [Theory]
    [InlineData(404, "RestoreObjectNotFound", 1)]
    [InlineData(503, "ManifestReadFailed", 3)]
    public async Task FailedManifestReadIsTerminalBeforeBarrier(int status, string reason, int attempts)
    {
        await using var server = new S3Stub { ExpectedSessionToken = null, GetError = _ => (status, "Error") };
        await Start(server);
        var restore = (await f.Read<ValkeyRestore>("restore")).Status!;
        Assert.Equal("Failed", restore.Phase);
        Assert.Equal(reason, restore.Conditions![0].Reason);
        Assert.Contains(BackupManifestFileName, restore.Conditions[0].Message);
        Assert.Equal(attempts, server.Reads.Count);
        Assert.Null((await f.F.Cluster()).Status!.Operation);
    }
}
