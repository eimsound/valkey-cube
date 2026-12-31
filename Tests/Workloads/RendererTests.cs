using System.Net;
using System.Security.Cryptography;
using System.Text;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Webhooks.V1alpha1;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Workloads;

public sealed class RendererTests
{
    private readonly InternalCredentialBundle credentials = InternalCredentialBundle.Generate();

    [Fact]
    public void ClusterOverlayResetsSavesAndSortsQuotedValues()
    {
        ValkeyClusterSpec spec = new()
        {
            Config = new() { ["notify-keyspace-events"] = "", ["maxmemory"] = "128mb", ["loglevel"] = "a \"b\\c" },
            Persistence = new() { SaveSchedules = ["60 100", "600 1"] }
        };
        var rendered = ValkeyConfigRenderer.RenderCluster(spec, MemberTier.Reader, credentials);
        Assert.Contains("save \"\"\nsave 60 100\nsave 600 1\n", rendered.Text);
        Assert.Contains("loglevel \"a \\\"b\\\\c\"\nmaxmemory 128mb\nnotify-keyspace-events \"\"", rendered.Text);
        Assert.Contains($"masterauth {credentials.ReplicationPassword}", rendered.Text);
        foreach (var line in new[] { "bind 0.0.0.0 -::", "cluster-enabled yes","cluster-config-file /data/nodes.conf",
            "cluster-allow-replica-migration no","cluster-replica-no-failover yes","tls-cluster yes","tls-replication yes",
            "tls-client-cert-file /etc/valkey-tls/tls.crt","tls-client-key-file /etc/valkey-tls/tls.key",
            "tls-auth-clients yes","port 0","tls-port 6379","appenddirname \"appendonlydir\"" })
            Assert.Contains(line, rendered.Text.Split('\n'));
        var core = ValkeyConfigRenderer.RenderCluster(spec, MemberTier.Core, credentials);
        Assert.DoesNotContain("cluster-replica-no-failover", core.Text);
        Assert.NotEqual(core.StaticHash, rendered.StaticHash);
    }

    [Fact]
    public void HashExcludesDynamicStateAndCredentials()
    {
        var spec = new ValkeyClusterSpec();
        string Hash() => ValkeyConfigRenderer.RenderCluster(spec, MemberTier.Core, InternalCredentialBundle.Generate()).StaticHash;
        var original = Hash();
        Assert.Equal(64, original.Length);
        spec.Config = new() { ["maxmemory"] = "1gb", ["loglevel"] = "debug" };
        spec.Tls.AutoReloadIntervalSeconds++;
        spec.Persistence.SaveSchedules = ["100 1"];
        Assert.Equal(original, Hash());
        spec.Config["databases"] = "4";
        var db = Hash();
        Assert.NotEqual(original, db);
        spec.Tls.RequireClientAuth = false;
        var tls = Hash();
        Assert.NotEqual(db, tls);
        spec.Tls.Enabled = false;
        Assert.NotEqual(tls, Hash());
    }

    [Theory]
    [InlineData("unknown", "no")]
    [InlineData("masterauth", "pw")]
    [InlineData("replicaof", "10.0.0.1 6379")]
    [InlineData("maxmemory", "1gb\ninclude x")]
    [InlineData("maxmemory", "1gb\t")]
    public void RejectsInvalidConfig(string key, string value)
    {
        var spec = new ValkeyClusterSpec { Config = new() { [key] = value } };
        Assert.Throws<ArgumentException>(() => ValkeyConfigRenderer.RenderCluster(spec, MemberTier.Core, credentials));
    }

    [Fact]
    public void SentinelSeparatesRuntimeStateFromManagedConfig()
    {
        var spec = new ValkeySentinelSpec { SentinelConfig = new() { ["loglevel"] = "notice", ["sentinel deny-scripts-reconfig"] = "yes" } };
        var voter = ValkeyConfigRenderer.RenderSentinelManaged(spec);
        Assert.Contains("bind 0.0.0.0 -::", voter.Text);
        Assert.Contains("tls-port 26379", voter.Text);
        Assert.Contains("tls-replication yes", voter.Text);
        Assert.Contains("sentinel deny-scripts-reconfig yes", voter.Text);
        Assert.Contains("aclfile /etc/valkey-acl/sentinel-users.acl", voter.Text);
        Assert.DoesNotContain("monitor", voter.Text);
        spec.SentinelConfig["loglevel"] = "debug";
        var debug = ValkeyConfigRenderer.RenderSentinelManaged(spec);
        Assert.NotEqual(voter.StaticHash, debug.StaticHash);
        spec.SentinelConfig.Remove("loglevel");
        Assert.Equal(voter, ValkeyConfigRenderer.RenderSentinelManaged(spec));
        spec.Tls.AutoReloadIntervalSeconds++;
        Assert.NotEqual(voter.StaticHash, ValkeyConfigRenderer.RenderSentinelManaged(spec).StaticHash);
        spec.Tls.AutoReloadIntervalSeconds--;
        spec.SentinelConfig["sentinel deny-scripts-reconfig"] = "no";
        Assert.NotEqual(voter.StaticHash, ValkeyConfigRenderer.RenderSentinelManaged(spec).StaticHash);
        spec.SentinelConfig["sentinel myid"] = "bad";
        Assert.Throws<ArgumentException>(() => ValkeyConfigRenderer.RenderSentinelManaged(spec));
        var seed = ValkeyConfigRenderer.RenderSentinelBootstrap(spec, IPAddress.Parse("10.0.0.2"), credentials);
        Assert.Contains("sentinel monitor mymaster 10.0.0.2 6379 2", seed);
        Assert.Contains("sentinel auth-user mymaster valkey-cube-sentinel-auth", seed);
        Assert.Contains("sentinel sentinel-user valkey-cube-sentinel-peer", seed);
        Assert.DoesNotContain("myid", seed);
        Assert.DoesNotContain("include", seed);
        spec.Tls.Enabled = false;
        var data = ValkeyConfigRenderer.RenderSentinelData(spec, MemberTier.Reader, credentials);
        Assert.Contains("bind 0.0.0.0 -::", data.Text);
        Assert.Contains("replica-priority 0", data.Text);
        Assert.Contains("cluster-enabled no", data.Text);
        Assert.Contains("port 6379\ntls-port 0", data.Text);
        Assert.Contains("save \"\"\n", data.Text);
        foreach (var key in new[] { "replicaof", "slaveof", "sentinel monitor", "myid" }) Assert.DoesNotContain(key, data.Text);
        Assert.Contains("replica-priority 100", ValkeyConfigRenderer.RenderSentinelData(spec, MemberTier.Core, credentials).Text);
    }

    [Fact]
    public void RotationAndPermissionsAreScopedToTheRightServer()
    {
        var bundle = credentials with { OperatorSecondaryPassword = "previous" };
        Assert.Equal(bundle, InternalCredentialBundle.FromSecret(new() { Data = bundle.ToSecretData() }));
        ApplicationUser App(string name) => new(new() { Username = name, AclRules = ["~app:*", "+@write"] }, "plaintext");
        var data = ValkeyAclRenderer.RenderData(bundle, true, true, [App("z"), App("a")]);
        var voter = ValkeyAclRenderer.RenderSentinel(bundle, true);
        static string Hash(string value) => "#" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(value)));
        foreach (var acl in new[] { data, voter })
        {
            Assert.StartsWith("user default off sanitize-payload -@all\n", acl);
            Assert.Contains($"user valkey-cube-operator on {Hash(bundle.OperatorPrimaryPassword)} {Hash("previous")} ~* &* +@all", acl);
            foreach (var secret in bundle.ToSecretData().Values) Assert.DoesNotContain(Encoding.UTF8.GetString(secret), acl);
            Assert.DoesNotContain("plaintext", acl);
        }
        var exporter = data.Split('\n').Single(line => line.StartsWith($"user {InternalUsers.Exporter} "));
        Assert.Contains("+cluster|slot-stats", exporter.Split(' '));
        Assert.DoesNotContain("+cluster|slot-stats", voter);
        Assert.Contains("+failover +client|pause", data);
        Assert.DoesNotContain("+sentinel", data);
        Assert.Contains($"user a on {Hash("plaintext")} resetkeys resetchannels -@all ~app:* +@write -@admin -@dangerous\nuser z", data);
        Assert.Contains("+sentinel", voter);
        Assert.DoesNotContain("sentinel-auth", voter);
        var minimal = ValkeyAclRenderer.RenderData(bundle, false, false);
        Assert.DoesNotContain("exporter", minimal);
        Assert.DoesNotContain("sentinel-auth", minimal);
    }

    [Theory]
    [InlineData("-@admin", "")]
    [InlineData("-@DaNgErOuS +@write", " +@write")]
    [InlineData("-@ADMIN ~app:* -@dangerous +get -get +get -@admin +@write", " ~app:* +get -get +get +@write")]
    [InlineData("-@dangerous -@admin -@DANGEROUS", "")]
    public void SafetyDeniesAppearOnceAfterAllGrants(string input, string expected)
    {
        var app = new ApplicationUser(new() { Username = "app", AclRules = [.. input.Split(' ')] }, "pw");
        var acl = ValkeyAclRenderer.RenderData(credentials, false, false, [app]);
        Assert.EndsWith($" resetkeys resetchannels -@all{expected} -@admin -@dangerous\n", acl);
        Assert.Equal(input, string.Join(' ', app.Spec.AclRules));
    }

    [Theory]
    [InlineData("default", "+get")]
    [InlineData("valkey-cube-admin", "+set")]
    [InlineData("app", "+SENTINEL|masters")]
    [InlineData("app", ">password")]
    [InlineData("app", "+@all")]
    [InlineData("app", "+get\nuser")]
    [InlineData("bad name", "+get")]
    [InlineData("app", "+@connection")]
    [InlineData("app", "+MONITOR")]
    [InlineData("app", "+slowlog|get")]
    [InlineData("app", "+commandlog|len")]
    [InlineData("app", "+client|list")]
    [InlineData("app", "+client|unblock")]
    [InlineData("app", "+client|no-evict")]
    public async Task AdmissionAndRenderingRejectUnsafeUsers(string username, string rule)
    {
        var app = new ApplicationUser(new() { Username = username, AclRules = [rule] }, "pw");
        app.Spec.TargetRef.Name = "cache";
        app.Spec.PasswordSecretRef.Name = "password";
        var admission = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            new ValkeyUserWebhook().ValidateCreateAsync(new ValkeyUser { Spec = app.Spec }));
        var rendering = Assert.Throws<ArgumentException>(() => ValkeyAclRenderer.RenderData(credentials, false, false, [app]));
        Assert.Equal(admission.Message, rendering.Message);
    }
}
