using System.Text.Json;
using Xunit;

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
        Assert.Equal("--slots", ValkeyToolContract.SlotsFlag);
        Assert.Equal("--object-key", ValkeyToolContract.ObjectKeyFlag);
        Assert.Equal("--expected-manifest-sha256", ValkeyToolContract.ExpectedManifestSha256Flag);
        Assert.Equal("--result-path", ValkeyToolContract.ResultPathFlag);
        Assert.Equal("accessKeyId", ValkeyToolContract.S3AccessKeyIdSecretKey);
        Assert.Equal("secretAccessKey", ValkeyToolContract.S3SecretAccessKeySecretKey);
        Assert.Equal("sessionToken", ValkeyToolContract.S3SessionTokenSecretKey);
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
