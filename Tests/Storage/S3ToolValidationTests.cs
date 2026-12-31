using ValkeyCube.Protocol;
using ValkeyCube.Tool;
using Xunit;
using static ValkeyCube.Protocol.ValkeyToolContract;

namespace ValkeyCube.Storage.Tests;

public sealed class S3ToolValidationTests
{
    [Theory]
    [InlineData("http://@localhost")]
    [InlineData("  https://@localhost")]
    [InlineData("https://user:private@localhost")]
    [InlineData("https://localhost?key=private")]
    [InlineData("http://localhost#private")]
    [InlineData("https://localhost?")]
    [InlineData("https://localhost#")]
    [InlineData("file:///private")]
    public async Task RejectEndpointBeforeReadingManifest(string endpoint)
    {
        using var error = new StringWriter();
        var code = await ValkeyToolCli.RunAsync([SubcommandUpload, VersionFlag, "1", S3EndpointFlag, endpoint,
            S3BucketFlag, "store", S3PrefixFlag, "id", ManifestPathFlag, "absent"], TextWriter.Null, error);
        Assert.Equal((int)ValkeyToolExitCode.Usage, code);
        Assert.Contains(S3EndpointFlag, error.ToString());
        Assert.DoesNotContain("private", error.ToString());
    }

    [Fact]
    public async Task RejectMixedCredentialDirectoryBeforeRestore()
    {
        await using var server = new S3Stub();
        var dir = Directory.CreateTempSubdirectory();
        try
        {
            File.WriteAllText(Path.Combine(dir.FullName, S3AccessKeyIdSecretKey), "access");
            File.WriteAllText(Path.Combine(dir.FullName, S3SecretAccessKeySecretKey), "secret");
            File.WriteAllText(Path.Combine(dir.FullName, "users.acl"), "private");
            using var error = new StringWriter();
            var code = await ValkeyToolCli.RunAsync([SubcommandRestore, VersionFlag, "1", S3EndpointFlag, server.Endpoint,
                S3BucketFlag, "store", S3PrefixFlag, "id", S3CredentialsFileFlag, dir.FullName, ShardIdFlag, "0",
                RdbPathFlag, "spool.rdb", DataDirectoryFlag, "data", AppendOnlyFlag, "true"], TextWriter.Null, error);
            Assert.Equal((int)ValkeyToolExitCode.Usage, code);
            Assert.Contains("credentials", error.ToString());
            Assert.Empty(server.Reads);
        }
        finally { dir.Delete(true); }
    }
}
