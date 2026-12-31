using System.Text;
using System.Text.Json.Nodes;
using ControllerRuntime;
using ControllerRuntime.Client;
using ControllerRuntime.Webhook;
using KubeMachinery.Schema;
using ValkeyCube.Protocol;
using ValkeyCube.Tests.Controllers;
using ValkeyCube.Webhooks.V1alpha1;
using Xunit;

namespace ValkeyCube.Tests.Integration;

[Collection("Integration")]
public sealed class BackupAdmissionTests
{
    [Fact]
    public async Task GeneratedRoutesAdmitSamplesAndRejectInvalidS3Endpoints()
    {
        using var fixture = new TopologyFixture();
        using var certs = new TestCertificates();
        await using var server = new KestrelWebhookServer(new() { Host = "127.0.0.1", Port = 0, Certificate = certs.Leaf });
        await using var manager = Ctrl.NewManager(options: new()
        {
            Scheme = ((IKubeClient)fixture.Client).Scheme,
            Client = fixture.Client,
            WebhookServer = server
        });
        ValkeyBackupWebhook.SetupWebhookWithManager(manager);
        ValkeyScheduledBackupWebhook.SetupWebhookWithManager(manager);
        ValkeyRestoreWebhook.SetupWebhookWithManager(manager);

        var root = new DirectoryInfo(AppContext.BaseDirectory);
        while (!Directory.Exists(Path.Join(root.FullName, "config/samples"))) root = root.Parent!;
        JsonObject Load(string path) => UnstructuredObject.FromYaml(File.ReadAllText(Path.Join(root.FullName, "config", path))).Content;
        var hooks = Load("webhook/manifests.yaml")["webhooks"]!.AsArray();
        using var http = new HttpClient(new HttpClientHandler
        {
            ServerCertificateCustomValidationCallback = (_, cert, _, _) => certs.Leaf.Equals(cert)
        });
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var running = server.StartAsync(stop.Token);
        try
        {
            await server.Started.WaitAsync(stop.Token);
            foreach (var kind in new[] { "valkeybackup", "valkeyscheduledbackup", "valkeyrestore" })
            {
                var hook = Assert.Single(hooks, h => h!["rules"]![0]!["resources"]![0]!.ToString() == kind + "s")!;
                var path = hook["clientConfig"]!["service"]!["path"]!.ToString();
                Assert.Equal("Fail", hook["failurePolicy"]!.ToString());
                Assert.Equal(["CREATE", "UPDATE"], hook["rules"]![0]!["operations"]!.AsArray().Select(op => op!.ToString()));
                var sample = Load($"samples/valkey_v1alpha1_{kind}.yaml");
                var invalid = sample.DeepClone();
                var spec = invalid["spec"]!.AsObject();
                if (kind == "valkeyrestore")
                {
                    spec.Remove("backupName");
                    spec["externalSource"] = new JsonObject { ["s3"] = new JsonObject { ["bucket"] = "store" }, ["manifestKey"] = "id/" + ValkeyToolContract.BackupManifestFileName };
                }
                var destination = spec["externalSource"] ?? (spec["template"] ?? spec)["destination"]!;
                destination["s3"]!["endpoint"] = "https://private@store.example";

                async Task Review(JsonNode obj, bool allowed, JsonNode? old = null)
                {
                    var request = new JsonObject
                    {
                        ["uid"] = "test",
                        ["operation"] = old == null ? "CREATE" : "UPDATE",
                        ["object"] = obj.DeepClone(),
                        ["oldObject"] = old?.DeepClone()
                    };
                    var review = new JsonObject { ["apiVersion"] = "admission.k8s.io/v1", ["kind"] = "AdmissionReview", ["request"] = request };
                    using var content = new StringContent(review.ToJsonString(), Encoding.UTF8, "application/json");
                    using var response = await http.PostAsync(server.BaseUrl + path, content, stop.Token);
                    response.EnsureSuccessStatusCode();
                    var result = JsonNode.Parse(await response.Content.ReadAsStringAsync(stop.Token))!["response"]!;
                    Assert.Equal(allowed, result["allowed"]!.GetValue<bool>());
                    if (!allowed) Assert.Contains("endpoint", result["status"]!["message"]!.ToString());
                }

                await Review(sample, true);
                await Review(invalid, false);
                await Review(invalid, false, sample);
            }
        }
        finally
        {
            await stop.CancelAsync();
            await running;
        }
    }
}
