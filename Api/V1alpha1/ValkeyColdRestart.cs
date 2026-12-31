using System.Text.Json.Serialization;
using KubeMachinery.Annotations;

namespace ValkeyCube.Api.V1alpha1;

public sealed partial class ValkeyColdNode
{
    [JsonPropertyName("pod")]
    public string Pod { get; set; } = "";

    [JsonPropertyName("nativeId")]
    public string NativeId { get; set; } = "";

    [JsonPropertyName("primaryId")]
    public string? PrimaryId { get; set; }

    [JsonPropertyName("pvcUid")]
    public string PvcUid { get; set; } = "";

    [JsonPropertyName("incarnation")]
    public int Incarnation { get; set; }

    [JsonPropertyName("shardId")]
    public int ShardId { get; set; }

    [JsonPropertyName("ip")]
    public string Ip { get; set; } = "";

    [JsonPropertyName("nativeShardId")]
    public string? NativeShardId { get; set; }

    [JsonPropertyName("configEpoch")]
    public long? ConfigEpoch { get; set; }

    [JsonPropertyName("slots")]
    [KubebuilderValidation(ListType = "atomic", MaxItems = 16384)]
    public List<int>? Slots { get; set; }
}

public sealed partial class ValkeyColdBaseline
{
    [JsonPropertyName("generation")]
    public long? Generation { get; set; }

    [JsonPropertyName("version")]
    public string Version { get; set; } = "";

    [JsonPropertyName("persistence")]
    public ValkeyPersistenceSpec Persistence { get; set; } = new();

    [JsonPropertyName("currentEpoch")]
    public long CurrentEpoch { get; set; }

    [JsonPropertyName("nodes")]
    [KubebuilderValidation(ListType = "atomic", MaxItems = 2048)]
    public List<ValkeyColdNode> Nodes { get; set; } = [];
}

public sealed partial class ValkeyColdRestart
{
    [JsonPropertyName("fingerprint")]
    public string Fingerprint { get; set; } = "";

    [JsonPropertyName("challenge")]
    public string? Challenge { get; set; }

    [JsonPropertyName("expiresAt")]
    public DateTime? ExpiresAt { get; set; }

    [JsonPropertyName("consumedId")]
    public string? ConsumedId { get; set; }

    [JsonPropertyName("podUids")]
    [KubebuilderValidation(MaxProperties = 2048)]
    public Dictionary<string, string>? PodUids { get; set; }

    [JsonPropertyName("runIds")]
    [KubebuilderValidation(MaxProperties = 2048)]
    public Dictionary<string, string>? RunIds { get; set; }

    [JsonPropertyName("meetSource")]
    public string? MeetSource { get; set; }

    [JsonPropertyName("meetTarget")]
    public string? MeetTarget { get; set; }

    [JsonPropertyName("sentAt")]
    public DateTime? SentAt { get; set; }

    [JsonPropertyName("failure")]
    public string? Failure { get; set; }
}
