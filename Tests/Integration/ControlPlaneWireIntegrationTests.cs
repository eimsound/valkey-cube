using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using ControllerRuntime;
using ControllerRuntime.Client;
using ControllerRuntime.Healthz;
using ControllerRuntime.Metrics;
using ControllerRuntime.Webhook;
using k8s.Models;
using KubeMachinery.Meta;
using KubeMachinery.Schema;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Api.V1alpha1.ApplyConfiguration;
using ValkeyCube.Controllers;
using ValkeyCube.Execution;
using ValkeyCube.Metrics;
using ValkeyCube.Observation;
using ValkeyCube.Tests.Controllers;
using ValkeyCube.Webhooks.V1alpha1;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Integration;

[Collection("Integration")]
public sealed class ControlPlaneWireIntegrationTests
{
    [Fact]
    public async Task AdmissionHealthAndMetricsOverLoopback()
    {
        MetricsRegistry.Default.AddMeter(ValkeyOperatorMetrics.MeterName);
        using var f = new TopologyFixture();
        using var certs = new TestCertificates();
        await using var webhook = new KestrelWebhookServer(new() { Host = "127.0.0.1", Port = 0, Certificate = certs.Leaf });
        await using var manager = Ctrl.NewManager(options: new()
        {
            Scheme = ((IKubeClient)f.Client).Scheme,
            Client = f.Client,
            WebhookServer = webhook
        });
        ValkeyClusterWebhook.SetupWebhookWithManager(manager);
        ValkeySentinelWebhook.SetupWebhookWithManager(manager);
        ValkeyUserWebhook.SetupWebhookWithManager(manager);
        await using var health = new HealthzServer("127.0.0.1:0");
        health.AddHealthzCheck("healthz", HealthzChecks.Ping);
        health.AddReadyzCheck("readyz", HealthzChecks.Ping);
        health.AddReadyzCheck("webhook", webhook.StartedChecker());
        await using var metrics = new MetricsServer(new MetricsServerOptions
        {
            BindAddress = "127.0.0.1:0",
            SecureServing = false,
            Registry = MetricsRegistry.Default
        });
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var servers = Task.WhenAll(webhook.StartAsync(stop.Token), health.StartAsync(stop.Token), metrics.StartAsync(stop.Token));
        try
        {
            await Task.WhenAll(webhook.Started, health.Started, metrics.Started).WaitAsync(stop.Token);
            using var http = new HttpClient(new HttpClientHandler
            {
                ServerCertificateCustomValidationCallback = (_, cert, _, _) => certs.Leaf.Equals(cert)
            });
            foreach (var endpoint in new[] { "/healthz", "/readyz" })
                Assert.Equal(HttpStatusCode.OK, (await http.GetAsync(health.BaseUrl + endpoint)).StatusCode);
            await Admission(http, webhook.BaseUrl);
            await f.Bootstrap();
            string url = metrics.BaseUrl + "/metrics";
            using var response = await http.GetAsync(url);
            response.EnsureSuccessStatusCode();
            Assert.Contains("version=0.0.4", response.Content.Headers.ContentType!.ToString());
            string[] lines = (await response.Content.ReadAsStringAsync()).Split('\n');
            foreach (string gauge in new[] { "target_healthy", "target_phase_info", "desired_shards", "ready_shards", "ready_members" })
                Assert.Contains(lines, l => l.StartsWith("valkey_cube_" + gauge + "{") && l.Contains("name=\"db\""));
            Assert.Contains(lines, l => l.StartsWith("valkey_cube_operations_total{"));
            Assert.Contains(lines, l => l.StartsWith("controller_runtime_webhook_requests_total{"));
            await f.Client.DeleteAsync(await f.Cluster());
            await f.Turn();
            await f.Turn();
            Assert.Empty(await f.Client.ListAsync<ValkeyCluster>());
            Assert.DoesNotContain((await http.GetStringAsync(url)).Split('\n'),
                l => l.StartsWith("valkey_cube_target_") && l.Contains("name=\"db\""));
        }
        finally
        {
            await stop.CancelAsync();
            await servers;
        }
    }

    private static async Task Admission(HttpClient http, string url)
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (!Directory.Exists(Path.Join(dir.FullName, "config/samples"))) dir = dir.Parent!;
        JsonObject Sample(string kind) => UnstructuredObject.FromYaml(File.ReadAllText(Path.Join(dir.FullName,
            "config/samples/valkey_v1alpha1_" + kind.ToLowerInvariant() + ".yaml"))).Content;

        async Task Review(JsonObject obj, string? error = null, JsonObject? old = null)
        {
            var kind = obj["kind"]!.ToString();
            var uid = Guid.NewGuid().ToString();
            JsonObject request = new()
            {
                ["uid"] = uid,
                ["operation"] = old == null ? "CREATE" : "UPDATE",
                ["name"] = obj["metadata"]!["name"]!.ToString(),
                ["namespace"] = "default",
                ["kind"] = new JsonObject { ["group"] = "valkey.valkey-cube.io", ["version"] = "v1alpha1", ["kind"] = kind },
                ["resource"] = new JsonObject { ["group"] = "valkey.valkey-cube.io", ["version"] = "v1alpha1", ["resource"] = kind.ToLowerInvariant() + "s" },
                ["userInfo"] = new JsonObject { ["username"] = "test" },
                ["object"] = obj.DeepClone(),
                ["oldObject"] = old?.DeepClone()
            };
            JsonObject review = new() { ["apiVersion"] = "admission.k8s.io/v1", ["kind"] = "AdmissionReview", ["request"] = request };
            using var content = new StringContent(review.ToJsonString(), Encoding.UTF8, "application/json");
            using var response = await http.PostAsync(url + "/validate-valkey-valkey-cube-io-v1alpha1-" + kind.ToLowerInvariant(), content);
            response.EnsureSuccessStatusCode();
            var result = JsonNode.Parse(await response.Content.ReadAsStringAsync())!["response"]!;
            Assert.Equal(uid, result["uid"]!.ToString());
            Assert.True(result["allowed"]!.GetValue<bool>() == (error == null), result.ToJsonString());
            if (error != null) Assert.Contains(error, result["status"]!["message"]!.ToString());
        }

        foreach (var kind in new[] { "ValkeyCluster", "ValkeySentinel", "ValkeyUser" })
        {
            var sample = Sample(kind);
            await Review(sample);
            var update = sample.DeepClone().AsObject();
            if (kind == "ValkeyUser") update["spec"]!["enabled"] = false;
            else update["spec"]![kind == "ValkeyCluster" ? "readersPerShard" : "readReplicas"] = 2;
            await Review(update, old: sample);
        }
        var cluster = Sample("ValkeyCluster");
        cluster["spec"]!["readersPerShard"] = 680;
        await Review(cluster);
        cluster["spec"]!["readersPerShard"] = 681;
        await Review(cluster, "2048", Sample("ValkeyCluster"));
        cluster = Sample("ValkeyCluster");
        cluster["spec"]!["pod"]!["image"] = "redis:7.2";
        await Review(cluster, "Redis images");
        cluster = Sample("ValkeyCluster");
        cluster["spec"]!["placement"]!["preferredZones"] = new JsonArray("az-a");
        await Review(cluster, "strictZoneQuorum");
        var old = Sample("ValkeyCluster");
        old["status"] = new JsonObject { ["operation"] = new JsonObject { ["id"] = "changing", ["phase"] = "Dispatched" } };
        var deletion = old.DeepClone().AsObject();
        deletion["spec"]!["storage"]!["retentionPolicy"]!["whenDeleted"] = "Delete";
        await Review(deletion, "Retain to Delete", old);
        var sentinel = Sample("ValkeySentinel");
        sentinel["spec"]!["sentinelReplicas"] = 4;
        await Review(sentinel, "odd number");
        sentinel["spec"]!["sentinelReplicas"] = 3;
        sentinel["spec"]!["tls"]!.AsObject().Remove("secretName");
        await Review(sentinel, "secretName");
        foreach (var token in new[] { "+client", "+@all", "clearselectors" })
        {
            var user = Sample("ValkeyUser");
            user["spec"]!["aclRules"] = new JsonArray(token);
            await Review(user, token == "+client" ? "unrestricted CLIENT" : "forbidden");
        }
    }

    [Fact]
    public async Task FourManagersShareTheClusterAndRespectShardConflicts()
    {
        using var f = new TopologyFixture(spec: new()
        {
            Tls = new() { Enabled = false },
            ShardAutoscaling = new() { Enabled = true, ScaleOutStabilizationSeconds = 60 }
        })
        { Used = 95 };
        var client = f.Client;
        var git = ValkeyClusterSpecApplyConfiguration.Create().WithReplicasPerShard(1)
            .WithConfig(new Dictionary<string, string> { ["timeout"] = "0" })
            .WithPod(ValkeyPodSpecApplyConfiguration.Create().WithImage("valkey/valkey:9.2.2"));
        Task ApplyGit() => client.ApplyAsync(ValkeyClusterApplyConfiguration.Create("db", "ns").WithSpec(git),
            new() { FieldManager = "argocd-controller" });
        await ApplyGit();
        await f.Bootstrap();
        var db = await f.Cluster();
        var machine = new OperationStateMachine(client, f.Clock);
        var snapshot = new ExecutionSnapshot(db, await new ClusterObserver(client, f).ObserveAsync(db));
        var cursor = new OperationStateMachine.Cursor(machine, snapshot);
        var op = cursor.Start("Restore", "cold");
        op.Phase = "Succeeded";
        await cursor.SaveAsync(op, default, "cold");
        var stale = new OperationStateMachine.Cursor(machine, snapshot);
        Assert.True(KubeErrorHelper.IsConflict(await Assert.ThrowsAnyAsync<Exception>(() => stale.SaveAsync(op, default))));
        // Force another topology status apply after the executor checkpoint.
        f.Unreachable.Add(1);
        await f.Turn();
        Assert.NotEqual("Ready", (await f.Cluster()).Status!.Phase);
        f.Unreachable.Clear();
        await f.Turn();
        Assert.Equal("Ready", (await f.Cluster()).Status!.Phase);
        f.Clock.Advance(59);
        await f.Turn();
        Assert.Equal(3, (await f.Cluster()).Spec!.Shards);
        f.Clock.Advance(2);
        await f.Turn();
        Assert.Contains(f.Events.Events, e => e.Reason == "ShardAutoscaled");
        git.WithReadersPerShard(3);
        Task ApplyShards(int count) => client.ApplyAsync(
            ValkeyClusterApplyConfiguration.Create("db", "ns").WithSpec(ValkeyClusterSpecApplyConfiguration.Create().WithShards(count)),
            new() { FieldManager = FieldManagers.ShardAutoscaler, Force = false });
        Assert.Equal(5, (await f.Cluster()).Spec!.Shards);
        await Task.WhenAll(ApplyGit(), ApplyShards(5));
        db = await f.Cluster();
        Assert.Equal(5, db.Spec!.Shards);
        Assert.Equal(3, db.Spec.ReadersPerShard);
        git.WithShards(5);
        await ApplyGit();
        var conflict = await Assert.ThrowsAnyAsync<Exception>(() => ApplyShards(6));
        Assert.Equal(HttpStatusCode.Conflict, KubeErrorHelper.GetStatusCode(conflict));
        db = await f.Cluster();
        Assert.Equal(5, db.Spec!.Shards);
        Assert.Equal(3, db.Spec.ReadersPerShard);
        Assert.Equal("0", db.Spec.Config!["timeout"]);
        Assert.Equal("valkey/valkey:9.2.2", db.Spec.Pod.Image);
        Assert.Equal(op.Id, db.Status!.Operation!.Id);
        Assert.Equal("cold", db.Status.CompletedRestoreUid);
        Assert.Equal(6, db.Status.Members!.Count);
        Assert.Equal(3, db.Status.CurrentShards);
        Assert.Equal(3, db.Status.ReadyShards);
        Assert.Equal(0, db.Status.CurrentReaders);
        Assert.Equal(0, db.Status.ReadyReaders);
        Assert.NotNull(db.Status.ObservedGeneration);
        Assert.NotNull(db.Status.NextShardId);
        Assert.NotNull(db.Status.NextMemberId);
        Assert.NotEmpty(db.Status.Conditions!);
        foreach (var manager in new[] { "argocd-controller", FieldManagers.ShardAutoscaler,
                     FieldManagers.OperationExecutor, FieldManagers.ClusterController })
            Assert.Contains(db.Metadata.ManagedFields, field => field.Manager == manager);
    }

    [Fact]
    public void ManagerOptionsExitBeforeClusterAccess()
    {
        using var output = new StringWriter();
        using var errors = new StringWriter();
        int? Parse(OperatorCliOptions options, string? env, params string[] args) => options.Parse(args, env, output, errors);
        Assert.Equal(0, Parse(new(), null, "--help"));
        Assert.Contains("--valkey-tool-image", output.ToString());
        Assert.Contains("--backup-job-ttl-seconds", output.ToString());
        Assert.Contains("--cluster-domain", output.ToString());
        var defaults = new OperatorCliOptions();
        Assert.Null(Parse(defaults, "  "));
        Assert.Equal("cluster.local", defaults.ClusterDomain);
        Assert.Equal(new ObservationOptions().ClusterDomain, defaults.ClusterDomain);
        Assert.Null(defaults.ToolImage);
        Assert.Null(defaults.BackupJobTtlSeconds);
        Assert.Equal(2, Parse(new(), "bad image"));
        Assert.Contains("VALKEY_TOOL_IMAGE", errors.ToString());
        var environment = new OperatorCliOptions();
        Assert.Null(Parse(environment, "registry/tool:v1", "--backup-job-ttl-seconds=0"));
        Assert.Equal("registry/tool:v1", environment.ToolImage);
        Assert.Equal(0, environment.BackupJobTtlSeconds);
        var options = new OperatorCliOptions();
        Assert.Null(Parse(options, "old", "--valkey-tool-image", "tool:v2", "--backup-job-ttl-seconds", "45", "--webhook-drain-delay=500ms"));
        Assert.Equal("tool:v2", options.ToolImage);
        Assert.Equal(45, options.BackupJobTtlSeconds);
        Assert.Equal(TimeSpan.FromMilliseconds(500), options.WebhookDrainDelay);
        Assert.Null(Parse(options, null, "--cluster-domain", "east-1.example"));
        Assert.Equal("east-1.example", options.ClusterDomain);
        Assert.Null(Parse(options, null, "--cluster-domain=corp.local"));
        Assert.Equal("corp.local", options.ClusterDomain);
        foreach (var flag in new[] { "--cluster-domain", "--cluster-domain=", "--cluster-domain=bad domain",
            "--cluster-domain=bad..domain", "--cluster-domain=-bad", "--cluster-domain=" + new string('a', 64),
            "--bad", "--valkey-tool-image", "--valkey-tool-image= ", "--valkey-tool-image=a b",
            "--backup-job-ttl-seconds=-1", "--backup-job-ttl-seconds=2147483648", "--backup-job-ttl-seconds=1.5", "--webhook-drain-delay=-1s" })
        {
            errors.GetStringBuilder().Clear();
            Assert.Equal(2, Parse(new(), null, flag));
            Assert.Contains(flag, errors.ToString());
        }
    }
}
