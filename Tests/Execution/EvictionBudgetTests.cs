using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using ControllerRuntime.Client;
using KubeMachinery.Schema;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Execution;

public sealed class EvictionBudgetTests
{
    private sealed class Api(bool conflict) : HttpMessageHandler, IRestMapper
    {
        internal readonly List<string> Phases = [];
        private int version = 1;
        private JsonNode? saved;
        internal int Reads;
        internal int Evictions;
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method == HttpMethod.Post)
            {
                Evictions++;
                Assert.EndsWith("/eviction", request.RequestUri!.AbsolutePath);
                return new(HttpStatusCode.TooManyRequests)
                {
                    Content = new StringContent("""{"kind":"Status","apiVersion":"v1","code":429,"reason":"TooManyRequests","message":"PDB"}""", Encoding.UTF8, "application/json")
                };
            }
            if (request.Method == HttpMethod.Get)
            {
                Reads++;
                return new(HttpStatusCode.OK) { Content = new StringContent(saved!.ToJsonString(), Encoding.UTF8, "application/json") };
            }
            Assert.EndsWith("/status", request.RequestUri!.AbsolutePath);
            Assert.Equal(HttpMethod.Patch, request.Method);
            Assert.Contains("fieldManager=" + FieldManagers.OperationExecutor, request.RequestUri.Query);
            Assert.Contains("force=true", request.RequestUri.Query);
            var root = JsonNode.Parse(await request.Content!.ReadAsStringAsync(cancellationToken))!;
            var meta = root["metadata"]!;
            Assert.Equal("uid", meta["uid"]!.GetValue<string>());
            Assert.Equal(version.ToString(), meta["resourceVersion"]!.GetValue<string>());
            if (conflict && version == 2)
            {
                saved!["metadata"]!["resourceVersion"] = (++version).ToString();
                saved["status"]!["phase"] = "Updating";
                return new(HttpStatusCode.Conflict)
                {
                    Content = new StringContent("""{"kind":"Status","apiVersion":"v1","code":409,"reason":"Conflict","message":"stale"}""", Encoding.UTF8, "application/json")
                };
            }
            saved = root;
            meta["resourceVersion"] = (++version).ToString();
            Phases.Add(root["status"]!["operation"]!["phase"]!.GetValue<string>());
            return new(HttpStatusCode.OK) { Content = new StringContent(root.ToJsonString(), Encoding.UTF8, "application/json") };
        }

        public ValueTask<RestMapping?> TryMapAsync(GroupVersionKind gvk, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<RestMapping?>(new(gvk, new(gvk.Group, gvk.Version, gvk.Kind.ToLowerInvariant() + "s"), ResourceScope.Namespaced));
        public ValueTask<RestMapping?> TryMapAsync(GroupVersionResource gvr, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public void Reset() { }
    }

    [Fact]
    public Task Http429RecordsBlockedWithoutFailure() => CheckBudgetAsync(false);

    internal static async Task CheckBudgetAsync(bool conflict)
    {
        var handler = new Api(conflict);
        using var http = new HttpClient(handler);
        var scheme = Scheme.CreateDefault();
        GroupVersionInfo.AddToScheme(scheme);
        using var client = new KubernetesApiClient(http, new Uri("https://test.invalid"), scheme, handler);
        var snapshot = new ExecutionSnapshot(new ValkeyCluster
        {
            Metadata = new() { Name = "db", NamespaceProperty = "ns", Uid = "uid", ResourceVersion = "1" },
            Spec = new()
        }, Cluster());
        var m = Node(0, 1);
        var plan = new TransitionPlan("RollingUpgrade", [new EvictMemberPodStep(m.Name, m.PodUid!, m.PvcName, m.PvcUid, null)], [], 3, 2, false);
        var executor = new TransitionExecutor(new(client), new FakeTransport());
        Assert.Equal(ExecutionStatus.BlockedByDisruptionBudget, await executor.ExecuteAsync(snapshot, plan,
            InternalCredentialBundle.Generate(), [], CancellationToken.None));
        Assert.Equal(["Dispatched", "Blocked"], handler.Phases);
        Assert.Equal(conflict ? 1 : 0, handler.Reads);
        // A fresh observation after reverting the upgrade must release the actual 429 checkpoint.
        var reverted = await client.GetAsync<ValkeyCluster>(new("ns", "db"));
        Assert.Equal(ExecutionStatus.Succeeded, await executor.VerifyAsync(new(reverted, Cluster()), new(), CancellationToken.None));
        Assert.Equal(["Dispatched", "Blocked", "Succeeded"], handler.Phases);
        Assert.Equal(1, handler.Evictions);
    }
}
