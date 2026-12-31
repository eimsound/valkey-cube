using System.Runtime.CompilerServices;
using System.Text.Json.Serialization;
using KubeMachinery.Apply.Builtins.Batch.V1;
using KubeMachinery.Apply.Builtins.Core.V1;
using KubeMachinery.Apply.Builtins.Policy.V1;
using KubeMachinery.Serialization;

[JsonSourceGenerationOptions(
    GenerationMode = JsonSourceGenerationMode.Metadata,
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    PropertyNameCaseInsensitive = true,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    UseStringEnumConverter = true)]
[JsonSerializable(typeof(k8s.Models.V1ObjectMeta))]
[JsonSerializable(typeof(ConfigMapApplyConfiguration))]
[JsonSerializable(typeof(JobApplyConfiguration))]
[JsonSerializable(typeof(PersistentVolumeClaimApplyConfiguration))]
[JsonSerializable(typeof(PodApplyConfiguration))]
[JsonSerializable(typeof(PodDisruptionBudgetApplyConfiguration))]
[JsonSerializable(typeof(SecretApplyConfiguration))]
[JsonSerializable(typeof(ServiceApplyConfiguration))]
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