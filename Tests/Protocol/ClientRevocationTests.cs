using Xunit;
using static ValkeyCube.Protocol.Tests.Loopback;

namespace ValkeyCube.Protocol.Tests;

public sealed class ClientRevocationTests
{
    [Theory]
    [InlineData("id=3 user=operator name=user=alice\nid=4 user=alice2\n", false)]
    [InlineData("id=3 user=Alice\nid=4 user=alice cmd=subscribe\n", true)]
    [InlineData("id=3 user=Alice\n", false)]
    [InlineData("", null)]
    [InlineData("user=operator\n", null)]
    [InlineData("id=3 user=alice\t\n", null)]
    [InlineData("id=3 id=4 user=operator\n", null)]
    [InlineData("id=3 user=operator\nid=4 flags=N\n", null)]
    [InlineData("id=3 user=alice2 user=operator\n", null)]
    [InlineData("id=3 user=\n", null)]
    public async Task ClientListRequiresUnambiguousSessionUsers(string rows, bool? expected)
    {
        using var server = new Loopback();
        var peer = server.Respond(async stream =>
        {
            await Expect(stream, "CLIENT", "LIST");
            await Send(stream, $"${rows.Length}\r\n{rows}\r\n");
        });
        using var client = await ValkeyClient.ConnectAsync(server.Options);
        if (expected.HasValue) Assert.Equal(expected.Value, await client.ClientHasUserAsync("alice"));
        else await Assert.ThrowsAsync<Resp3ProtocolException>(() => client.ClientHasUserAsync("alice"));
        await peer;
    }
}
