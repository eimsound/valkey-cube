using System.Text.Json;
using Xunit;
using static ValkeyCube.Protocol.ValkeyToolContract;

namespace ValkeyCube.Protocol.Tests;

public sealed class ValkeyToolContractTests
{
    [Fact]
    public void ContractConstants_MatchValkey92Baseline()
    {
        Assert.Equal(1, ValkeyToolContract.ContractVersion);
        Assert.Equal("VALKEY081", ValkeyToolContract.SupportedRdbMagic);
        Assert.Equal("9.2.0", ValkeyToolContract.SupportedValkeyMinimumVersion);
    }

    [Fact]
    public void JobFlagsAndSecretKeysAreStable()
    {
        Assert.Equal("--source-topology", SourceTopologyFlag);
        Assert.Equal("--expected-shard-count", ExpectedShardCountFlag);
        Assert.Equal("--slots", ValkeyToolContract.SlotsFlag);
        Assert.Equal("--object-key", ValkeyToolContract.ObjectKeyFlag);
        Assert.Equal("--expected-manifest-sha256", ValkeyToolContract.ExpectedManifestSha256Flag);
        Assert.Equal("--result-path", ValkeyToolContract.ResultPathFlag);
        Assert.Equal("accessKeyId", ValkeyToolContract.S3AccessKeyIdSecretKey);
        Assert.Equal("secretAccessKey", ValkeyToolContract.S3SecretAccessKeySecretKey);
        Assert.Equal("sessionToken", ValkeyToolContract.S3SessionTokenSecretKey);
    }

    private static readonly ShardBackupArtifact First = new("7", "7.rdb", 1, "hash", "id", 0, [new(0, 8191)]);
    private static readonly ShardBackupArtifact Second = new("9", "9.rdb", 1, "hash", "id", 0, [new(8192, 16383)]);
    private static readonly BackupManifest Cluster = new(ContractVersion, "b", "t", DateTimeOffset.UnixEpoch,
        ClusterTopology, 2, [First, Second]);

    [Theory]
    [InlineData("expectedShardCount")]
    [InlineData("sourceTopology")]
    public void SourceMetadataIsRequiredOnTheWire(string field)
    {
        var type = ProtocolJsonContext.Default.BackupManifest;
        var node = JsonSerializer.SerializeToNode(Cluster, type)!.AsObject();
        Assert.True(node.Remove(field));
        Assert.Throws<JsonException>(() => JsonSerializer.Deserialize(node.ToJsonString(), type));
    }

    [Fact]
    public void ClusterRequiresDeclaredDistinctShardsAndEverySlotExactlyOnce()
    {
        Assert.True(Cluster.HasCompleteCoverage());
        Assert.False((Cluster with { SourceTopology = "unknown" }).HasCompleteCoverage());
        Assert.False((Cluster with { ExpectedShardCount = 3 }).HasCompleteCoverage());
        Assert.False((Cluster with { ExpectedShardCount = 1, Shards = [First] }).HasCompleteCoverage());
        Assert.False((Cluster with { Shards = [First, Second with { ShardId = First.ShardId }] }).HasCompleteCoverage());
        Assert.False((Cluster with { Shards = [First, null!] }).HasCompleteCoverage());
        foreach (var range in new SlotRange[] { new(8193, 16383), new(8191, 16383), new(8192, 16384),
            new(8192, 16382), new(-1, 16383), new(16383, 8192) })
            Assert.False((Cluster with { Shards = [First, Second with { Slots = [range] }] }).HasCompleteCoverage());
    }

    [Fact]
    public void SentinelRequiresExactlyOneSlotlessShard()
    {
        var shard = First with { Slots = [] };
        var sentinel = Cluster with { SourceTopology = SentinelTopology, ExpectedShardCount = 1, Shards = [shard] };
        Assert.True(sentinel.HasCompleteCoverage());
        Assert.False((sentinel with { Shards = [First] }).HasCompleteCoverage());
        Assert.False((sentinel with { ExpectedShardCount = 0, Shards = [] }).HasCompleteCoverage());
        Assert.False((sentinel with { ExpectedShardCount = 2, Shards = [shard, Second with { Slots = [] }] }).HasCompleteCoverage());
    }

    [Fact]
    public void UploadSummaryUsesV1CamelCaseAndLongLengths()
    {
        var summary = new ToolUploadSummary(1, "b", "t", "p/backup-manifest.json", new string('a', 64), 4294967296, 2);
        var context = ProtocolJsonContext.Default.ToolUploadSummary;
        var json = JsonSerializer.Serialize(summary, context);
        Assert.Equal("""
            {"contractVersion":1,"backupUid":"b","targetUid":"t","manifestKey":"p/backup-manifest.json","manifestSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","totalBytes":4294967296,"shardCount":2}
            """, json);
        Assert.Equal(summary, JsonSerializer.Deserialize(json, context));
    }
}
