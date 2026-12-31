using System.Text;
using ControllerRuntime.Client;
using Microsoft.Extensions.Logging;
using ValkeyCube.Controllers;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

// TopologyFixture registers process-wide meters for the same target as the finalizer tests.
[CollectionDefinition("Config sync", DisableParallelization = true)]
public sealed class ConfigSyncCollection;

[Collection("Config sync")]
public sealed class ConfigSyncRetryTests
{
    private sealed class Capture : ILogger<ValkeyClusterReconciler>
    {
        internal readonly List<string> Warnings = [];
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel level) => true;
        public void Log<TState>(LogLevel level, EventId id, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (level != LogLevel.Warning) return;
            Assert.Null(exception);
            Assert.Contains(Assert.IsAssignableFrom<IEnumerable<KeyValuePair<string, object?>>>(state),
                p => p.Key == "Operation" && Equals(p.Value, "ConfigSync"));
            Warnings.Add(formatter(state, exception));
        }
    }

    [Fact]
    public async Task WatchEventsDoNotRepeatWritesLogsOrCommandsAndRemovalRefreshesFiles()
    {
        using var f = new TopologyFixture();
        await f.Bootstrap();
        var log = new Capture();
        var controller = new ValkeyClusterReconciler(f.Client, ((IKubeClient)f.Client).Scheme, log, probe: f, transport: f.Wire,
            eventRecorder: f.Events, timeProvider: f.Clock);
        var root = await f.Cluster();
        root.Spec!.Config = new() { ["maxclients"] = "9999" };
        await f.Client.UpdateAsync(root);
        int baseline = f.Wire.Sent.Count;
        f.Wire.OnSend = _ => throw new Resp3ServerException(new Resp3Value.SimpleError(
            "ERR CONFIG SET failed\r\nAUTH secret-password " + new string('x', 2000)));

        var result = await controller.ReconcileAsync(new(TopologyFixture.Key));
        Assert.Equal(TimeSpan.FromSeconds(5), result.RequeueAfter);
        root = await f.Cluster();
        var status = root.Status!;
        var message = status.Operation!.Message!;
        Assert.Equal("Failed", status.Operation.Phase);
        Assert.Equal("Degraded", status.Phase);
        Assert.Contains("CONFIG SET maxclients", message);
        Assert.Contains("db-vkc-s0-0", message);
        Assert.Contains("nofile", message);
        Assert.InRange(message.Length, 1, 512);
        Assert.DoesNotContain("secret-password", message);
        Assert.DoesNotContain("9999", message);
        Assert.Contains(status.Conditions!, c => c.Type == "Degraded" && c.Reason == "ConfigSyncFailed" && c.Message == message);
        Assert.Contains(message, Assert.Single(log.Warnings));
        Assert.DoesNotContain("secret-password", log.Warnings[0]);
        var events = f.Events.Events.Count;
        var files = await f.Acl();
        Assert.Contains("maxclients 9999", Encoding.UTF8.GetString(files.Data[PodBuilder.DataConfig(MemberTier.Core)]));
        f.Clock.Advance(3);
        for (var i = 0; i < 5; i++)
            Assert.Equal(TimeSpan.FromSeconds(2), (await controller.ReconcileAsync(new(TopologyFixture.Key))).RequeueAfter);
        Assert.Equal(root.Metadata.ResourceVersion, (await f.Cluster()).Metadata.ResourceVersion);
        Assert.Equal(files.Metadata.ResourceVersion, (await f.Acl()).Metadata.ResourceVersion);
        Assert.Equal("set maxclients 9999", Assert.Single(f.Wire.Sent.Skip(baseline)));
        Assert.Single(log.Warnings);
        Assert.Equal(events, f.Events.Events.Count);

        f.Clock.Advance(2);
        Assert.Equal(TimeSpan.FromSeconds(10), (await f.Turn()).RequeueAfter);
        Assert.Equal(baseline + 2, f.Wire.Sent.Count);
        root = await f.Cluster();
        root.Spec!.Config = null;
        await f.Client.UpdateAsync(root);
        await f.Turn();
        foreach (var tier in new[] { MemberTier.Core, MemberTier.Reader })
            Assert.DoesNotContain("maxclients", Encoding.UTF8.GetString((await f.Acl()).Data[PodBuilder.DataConfig(tier)]));
        await f.Turn();
        Assert.Equal(baseline + 2, f.Wire.Sent.Count);
        Assert.Equal("Ready", (await f.Cluster()).Status!.Phase);
    }
}
