using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Workloads;

public sealed class ConfigAliasTests
{
    [Theory]
    [InlineData("SLOWLOG-max-len", "commandlog-slow-execution-max-len")]
    [InlineData("slowlog-log-slower-than", "COMMANDLOG-execution-slower-than")]
    public void RenderingRejectsAliasPairsEvenWhenAdmissionWasBypassed(string alias, string canonical)
    {
        var credentials = InternalCredentialBundle.Generate();
        Dictionary<string, string> config = new() { [alias] = "12", [canonical] = "13" };
        Assert.Throws<ArgumentException>(() =>
            ValkeyConfigRenderer.RenderCluster(new() { Config = config }, MemberTier.Core, credentials));
        Assert.Throws<ArgumentException>(() =>
            ValkeyConfigRenderer.RenderSentinelData(new() { Config = config }, MemberTier.Reader, credentials));
        config.Remove(canonical);
        var rendered = ValkeyConfigRenderer.RenderCluster(new() { Config = config }, MemberTier.Core, credentials);
        Assert.Contains(alias.ToLowerInvariant() + " 12\n", rendered.Text);
    }
}
