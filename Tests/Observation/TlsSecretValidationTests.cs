using System.Text;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Workloads;
using Xunit;

namespace ValkeyCube.Tests.Observation;

public sealed class TlsSecretValidationTests
{
    private static WorkloadTarget Target(bool cluster, bool mutual)
    {
        var metadata = new V1ObjectMeta { Name = "db", NamespaceProperty = "ns", Uid = "target" };
        var tls = new ValkeyTlsSpec { SecretName = "custom-tls", RequireClientAuth = mutual };
        return cluster
            ? new(new ValkeyCluster { Metadata = metadata, Spec = new() { Tls = tls } })
            : new(new ValkeySentinel { Metadata = metadata, Spec = new() { Tls = tls } });
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public void AcceptsIntermediateChainAndRotatingRootsWithCustomServiceAliases(bool cluster, bool mutual)
    {
        using var original = new TlsSecretFixture();
        using var next = new TlsSecretFixture();
        var target = Target(cluster, mutual);
        target.Metrics.Enabled = true;
        var (secret, identity) = next.Issue(cluster
            ? ["DB-VKC-CLIENT", "db-vkc-read.ns.svc"]
            : ["db-vks-primary.ns", "db-vks-read.ns.svc.corp.local", "db-vks-sentinel"], intermediate: true);
        secret.Data["ca.crt"] = Encoding.ASCII.GetBytes(original.Ca + "\n" + next.Ca);
        var (pem, issue) = TlsSecretValidation.Read(target, secret, "corp.local", next.Now);
        using (pem)
        {
            Assert.Null(issue);
            Assert.Equal(identity.Sha256Fingerprint, pem!.Leaf.Sha256Fingerprint);
            Assert.Equal(mutual, pem.Options("test").ClientCertificate != null);
        }
    }

    [Theory]
    [InlineData(true, "db-vkc-client")]
    [InlineData(true, "db-vkc-read")]
    [InlineData(false, "db-vks-primary")]
    [InlineData(false, "db-vks-read")]
    [InlineData(false, "db-vks-sentinel")]
    public void PodWildcardAndCommonNameCannotReplaceAServiceSan(bool cluster, string omitted)
    {
        using var ca = new TlsSecretFixture();
        string[] names = cluster ? ["db-vkc-client", "db-vkc-read", "*.db-vkc-peers.ns.svc.cluster.local"]
            : ["db-vks-primary", "db-vks-read", "db-vks-sentinel", "*.db-vks-sent-hl.ns.svc.cluster.local"];
        var (secret, _) = ca.Issue(names.Except([omitted]).ToArray(), commonName: omitted);
        var (bundle, issue) = TlsSecretValidation.Read(Target(cluster, true), secret, "cluster.local", ca.Now);
        using (bundle)
        {
            Assert.Equal(TlsSecretProblem.TlsServiceSanMismatch, issue!.Problem);
            Assert.Contains(omitted, issue.Message);
        }
    }

    [Fact]
    public void OnlyTheSuppliedCaCanAnchorTheChainAndValidityIsCheckedAtObservation()
    {
        using var ca = new TlsSecretFixture();
        using var other = new TlsSecretFixture();
        var (secret, _) = ca.Issue(["*.ns.svc.cluster.local"]);
        TlsSecretProblem? Check(DateTimeOffset now)
        {
            var (bundle, issue) = TlsSecretValidation.Read(Target(true, false), secret, "cluster.local", now);
            bundle?.Dispose();
            return issue?.Problem;
        }
        Assert.Null(Check(ca.Now));
        Assert.Equal(TlsSecretProblem.TlsCertificateNotYetValid, Check(ca.Now.AddDays(-2)));
        Assert.Equal(TlsSecretProblem.TlsCertificateExpired, Check(ca.Now.AddDays(2)));
        secret.Data["tls.crt"] = [.. secret.Data["tls.crt"], .. Encoding.ASCII.GetBytes("\n" + ca.Ca)];
        secret.Data["ca.crt"] = Encoding.ASCII.GetBytes(other.Ca);
        Assert.Equal(TlsSecretProblem.InvalidTlsCa, Check(ca.Now));
    }

    [Theory]
    [InlineData("ca.crt", TlsSecretProblem.InvalidTlsCa)]
    [InlineData("tls.crt", TlsSecretProblem.InvalidTlsCertificate)]
    public void ReportsTheBrokenFileWithoutEchoingPem(string field, TlsSecretProblem problem)
    {
        using var ca = new TlsSecretFixture();
        var (secret, _) = ca.Issue(["*.ns.svc.cluster.local"]);
        foreach (var bytes in new[] { "sensitive-value"u8.ToArray(), Array.Empty<byte>() })
        {
            secret.Data[field] = bytes;
            var (bundle, issue) = TlsSecretValidation.Read(Target(true, true), secret, "cluster.local", ca.Now);
            Assert.Null(bundle);
            Assert.Equal(problem, issue!.Problem);
            Assert.Contains(field, issue.Message);
            Assert.DoesNotContain("sensitive-value", issue.Message);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void WrongOrMissingServerKeyAlwaysFails(bool mutual)
    {
        using var ca = new TlsSecretFixture();
        var (secret, _) = ca.Issue(["*.ns.svc.cluster.local"]);
        var (other, _) = ca.Issue([]);
        foreach (var key in new[] { other.Data["tls.key"], "private-value"u8.ToArray(), Array.Empty<byte>() })
        {
            secret.Data["tls.key"] = key;
            var (bundle, issue) = TlsSecretValidation.Read(Target(false, mutual), secret, "cluster.local", ca.Now);
            using (bundle)
            {
                Assert.Equal(TlsSecretProblem.InvalidTlsKey, issue!.Problem);
                Assert.DoesNotContain("private-value", issue.Message);
                Assert.Equal(!mutual, bundle != null);
            }
        }
    }
}
