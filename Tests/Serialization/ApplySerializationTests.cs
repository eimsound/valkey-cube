using System.Text.Json;
using System.Text.Json.Nodes;
using KubeMachinery.Apply;
using KubeMachinery.Apply.Builtins.Batch.V1;
using KubeMachinery.Apply.Builtins.Core.V1;
using KubeMachinery.Serialization;
using ValkeyCube.Tests.Workloads;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Serialization;

public sealed class ApplySerializationTests
{
    [Fact]
    public void ManagerContextMatchesFullResolverForWorkloadApplyTypes()
    {
        var target = BuilderTests.Target();
        var member = new WorkloadMember(MemberRole.Primary, 0, 1, 0);
        var config = ValkeyConfigRenderer.RenderCluster(target.Cluster!, member.Tier, InternalCredentialBundle.Generate());
        var pod = PodBuilder.Build(target, member, config);
        IApplyConfiguration[] workloads =
        [
            ConfigMapApplyConfiguration.Create("config", "ns").WithData(new Dictionary<string, string> { ["k"] = "v" }),
            SecretApplyConfiguration.Create("secret", "ns").WithData(new Dictionary<string, byte[]> { ["k"] = [1, 2] }),
            JobApplyConfiguration.Create("job", "ns").WithSpec(new()
            {
                Template = PodTemplateSpecApplyConfiguration.Create().WithSpec(pod.Spec!)
            }),
            PvcBuilder.Build(target, member),
            pod,
            .. ServiceBuilder.Build(target),
            .. PdbBuilder.Build(target)
        ];

        // Simulate both resolver chains independently, including Kubernetes wire converters.
        var full = new JsonSerializerOptions(KubeJsonSerializer.DefaultOptions);
        Assert.True(full.TypeInfoResolverChain.Remove(OperatorJsonContext.Default));
        full.MakeReadOnly();
        var manager = new JsonSerializerOptions(full) { TypeInfoResolver = OperatorJsonContext.Default };
        manager.MakeReadOnly();
        foreach (var item in workloads)
        {
            var original = JsonSerializer.SerializeToNode(item, full.GetTypeInfo(item.GetType()));
            var info = manager.GetTypeInfo(item.GetType());
            var serialized = JsonSerializer.SerializeToNode(item, info);
            Assert.True(JsonNode.DeepEquals(original, serialized), item.Kind);
            var copy = JsonSerializer.Deserialize(serialized, info);
            Assert.True(JsonNode.DeepEquals(original, JsonSerializer.SerializeToNode(copy, info)), item.Kind);
        }
    }
}
