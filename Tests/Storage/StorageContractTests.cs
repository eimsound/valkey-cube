using Xunit;

namespace ValkeyCube.Storage.Tests;

public sealed class StorageContractTests
{
    [Fact]
    public void ExpectedManifestFileName_MatchesProtocolContract()
    {
        Assert.Equal("backup-manifest.json", StorageContract.ExpectedManifestFileName);
    }
}
