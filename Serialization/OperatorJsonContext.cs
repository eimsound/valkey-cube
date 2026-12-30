using System.Runtime.CompilerServices;
using System.Text.Json.Serialization;
using KubeMachinery.Serialization;

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    PropertyNameCaseInsensitive = true,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    UseStringEnumConverter = true)]
[JsonSerializable(typeof(k8s.Models.V1ObjectMeta))]
internal partial class OperatorJsonContext : JsonSerializerContext
{
    [ModuleInitializer]
    internal static void Initialize()
    {
        KubeJsonSerializer.RegisterTypeInfoResolver(Default);
        // +kubebuilder:scaffold:resolvers
    }
}

// +kubebuilder:scaffold:json