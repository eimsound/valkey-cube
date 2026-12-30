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
}
