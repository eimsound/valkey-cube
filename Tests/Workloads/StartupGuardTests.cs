using System.Diagnostics;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Workloads;

public sealed class StartupGuardTests : IDisposable
{
    private const string Expected = "uid:cache:1";
    private const string Native = "1234567890123456789012345678901234567890";
    private readonly string root = Directory.CreateTempSubdirectory().FullName;
    private string Data(string name) => Path.Combine(root, "data", name);
    private string Marker => Data(".valkey-cube-incarnation");

    public StartupGuardTests()
    {
        Directory.CreateDirectory(Data("lost+found"));
        File.WriteAllText(Path.Combine(root, "guard.sh"), StartupGuardScript.Script);
        foreach (var binary in new[] { "valkey-server", "valkey-sentinel" })
        {
            var file = Path.Combine(root, binary);
            File.WriteAllText(file, "#!/bin/sh\nprintf '%s %s' \"$0\" \"$1\"\n");
            if (!OperatingSystem.IsWindows()) File.SetUnixFileMode(file, UnixFileMode.UserRead | UnixFileMode.UserExecute);
        }
    }

    public void Dispose() => Directory.Delete(root, true);

    private string Run(string mode, int status, string? native = null)
    {
        var start = new ProcessStartInfo("/bin/sh")
        {
            WorkingDirectory = root,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            ArgumentList = { "guard.sh", mode, Expected }
        };
        start.Environment["PATH"] = root + ":/usr/bin:/bin";
        start.Environment["DATA_DIR"] = Data("").TrimEnd('/');
        start.Environment["CONFIG_DIR"] = root;
        start.Environment["EXPECTED_NATIVE_ID"] = native;
        using var process = Process.Start(start)!;
        Assert.True(process.WaitForExit(5000));
        var error = process.StandardError.ReadToEnd();
        var output = process.StandardOutput.ReadToEnd();
        Assert.True(process.ExitCode == status, $"exit {process.ExitCode} expected {status}: {error}");
        if (status != 0)
        {
            Assert.Empty(output);
            Assert.NotEmpty(error);
        }
        return output;
    }

    private static void Private(string path)
    {
        if (!OperatingSystem.IsWindows())
            Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, File.GetUnixFileMode(path));
    }

    [Fact]
    public void FreshBootAndForeignIncarnation()
    {
        Assert.Equal($"{root}/valkey-server {root}/managed.conf", Run("cluster-data", 0));
        Assert.Equal(Expected + "\n", File.ReadAllText(Marker));
        Private(Marker);
        foreach (var foreign in new[] { "other:cache:1", "uid:cache:2", Expected + "\n\n" })
        {
            File.WriteAllText(Marker, foreign);
            Run("cluster-data", 78);
            Assert.Equal(foreign, File.ReadAllText(Marker));
        }
    }

    [Theory]
    [InlineData("dump.rdb", true)]
    [InlineData("appendonlydir", true)]
    [InlineData("nodes.conf", false)]
    [InlineData("valkey.conf", false)]
    [InlineData("sentinel.conf", false)]
    [InlineData(".restore-partial", false)]
    public void RestoreOnlyPermitsPayload(string file, bool allowed)
    {
        if (file == "appendonlydir") Directory.CreateDirectory(Data(file));
        else File.WriteAllText(Data(file), "restored");
        Run("cluster-data", 78);
        Assert.False(File.Exists(Marker));
        File.WriteAllText(Data(".valkey-restore-complete"), "");
        Run("cluster-data", allowed ? 0 : 78);
        Assert.Equal(allowed, File.Exists(Marker));
    }

    [Fact]
    public void ClusterIdentityMustBeUniqueAndExact()
    {
        Run("cluster-data", 0);
        var line = $"{Native} 10.0.0.1:6379@16379 master,myself - 0 0 1 connected\n";
        var nodes = Data("nodes.conf");
        File.WriteAllText(nodes, line + "vars currentEpoch 1 lastVoteEpoch 0\n");
        Run("cluster-data", 0, Native);
        Run("cluster-data", 79, new string('b', 40));
        foreach (var bad in new[] { line + line, line.Replace("myself", "notmyself"), line.Replace(Native, "abc"), line.Replace(Native, new string('A', 40)) })
        {
            File.WriteAllText(nodes, bad);
            Run("cluster-data", 79);
        }
    }

    [Fact]
    public void SentinelDataPreservesRewritesAndRepairsMissingInclude()
    {
        var file = Data("valkey.conf");
        Assert.EndsWith($"valkey-server {file}", Run("sentinel-data", 0));
        Private(file);
        var include = $"include {root}/managed.conf\n";
        Assert.Equal(include, File.ReadAllText(file));
        File.WriteAllText(file, "replicaof 10.1.2.3 6379");
        Run("sentinel-data", 0);
        Run("sentinel-data", 0);
        Assert.Equal("replicaof 10.1.2.3 6379\n" + include, File.ReadAllText(file));
    }

    [Fact]
    public void VoterCopiesOnceThenRequiresMatchingMyId()
    {
        var seed = Path.Combine(root, "sentinel-bootstrap.conf");
        var file = Data("sentinel.conf");
        var original = $"dir /data\ninclude {root}/sentinel-managed.conf\n";
        File.WriteAllText(seed, original);
        Assert.EndsWith($"valkey-sentinel {file}", Run("sentinel-voter", 0));
        Assert.Equal(original, File.ReadAllText(file));
        Private(file);
        Run("sentinel-voter", 79);
        File.WriteAllText(seed, "changed");
        File.WriteAllText(file, $"sentinel myid {Native}\n");
        Run("sentinel-voter", 0, Native);
        Assert.Contains($"include {root}/sentinel-managed.conf", File.ReadAllText(file));
        Assert.DoesNotContain("changed", File.ReadAllText(file));
        Run("sentinel-voter", 79, new string('a', 40));
        File.AppendAllText(file, $"sentinel myid {Native}\n");
        Run("sentinel-voter", 79);
        File.Delete(file);
        Run("sentinel-voter", 79, Native);
        Assert.False(File.Exists(file));
    }
}
