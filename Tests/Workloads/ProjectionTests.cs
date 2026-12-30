using System.Net;
using System.Text;
using ControllerRuntime.Client;
using k8s.Models;
using KubeMachinery.Apply.Builtins.Core.V1;
using KubeMachinery.Schema;
using KubeMachinery.Serialization;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Workloads.BuilderTests;

namespace ValkeyCube.Tests.Workloads;

public sealed class ProjectionTests
{
    private readonly InMemoryFakeClient client = new FakeClientBuilder().WithScheme(Scheme.CreateDefault()).Build();
    private readonly CancellationToken ct = CancellationToken.None;

    [Fact]
    public async Task ExplicitInventoryPrunesOnlyRetiredOwnedShardBudgets()
    {
        var target = Target();
        var projector = new WorkloadProjector(client, target);
        await projector.ApplyInfrastructureAsync([0, 2, 7], ct);
        await new WorkloadProjector(client, Target(uid: "foreign")).ApplyAsync(
            PdbBuilder.Build(Target(uid: "foreign"), [9]).Single(), ct);
        await projector.ApplyInfrastructureAsync(null, ct);
        Assert.Contains(await client.ListAsync<V1PodDisruptionBudget>(), p => p.Metadata.Name == target.Names.ShardPdb(7));
        await projector.ApplyInfrastructureAsync([0, 2], ct);
        Assert.Equal(new[] { 0, 2, 9 }.Select(target.Names.ShardPdb),
            (await client.ListAsync<V1PodDisruptionBudget>()).Select(p => p.Metadata.Name).Order());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SsaIsStableAndPreservesExternalFields(bool cluster)
    {
        var t = Target(cluster);
        int writes = 0;
        var projector = new WorkloadProjector(client, t) { BeforeWrite = () => writes++ };
        t.Metrics.Enabled = true;
        var creds = InternalCredentialBundle.Generate();
        var member = new WorkloadMember(MemberRole.Primary, 0, 1, cluster ? 0 : null);
        var key = new NamespacedName(t.Namespace, t.Names.Pod(member));
        async Task Project()
        {
            await projector.ApplyFilesAsync(creds, [], IPAddress.Loopback, ct);
            await projector.ApplyInfrastructureAsync(null, ct);
            await projector.ApplyMemberAsync(member, creds, ct);
        }
        await Project();
        await client.ApplyAsync(PodApplyConfiguration.Create(key.Name, key.Namespace)
            .WithAnnotations(new Dictionary<string, string> { ["gitops.example/revision"] = "one" }), new() { FieldManager = "gitops" }, ct);
        var before = await client.GetAsync<V1Pod>(key);
        var pvc = await client.GetAsync<V1PersistentVolumeClaim>(new(t.Namespace, t.Names.Pvc(member)));
        var service = await client.GetAsync<V1Service>(new(t.Namespace, t.Names.Peers));
        var secret = await client.GetAsync<V1Secret>(new(t.Namespace, t.Names.Acl));
        Assert.Equal(creds, InternalCredentialBundle.FromSecret(secret));
        Assert.Contains(creds.ReplicationPassword, Encoding.UTF8.GetString(secret.Data["core.conf"]));
        var config = await client.GetAsync<V1ConfigMap>(new(t.Namespace, t.Names.Config));
        Assert.DoesNotContain(config.Data.Values, v => v.Contains(creds.ReplicationPassword));
        Assert.True(writes > 0);
        writes = 0;
        await Project();
        Assert.Equal(0, writes);
        var after = await client.GetAsync<V1Pod>(key);
        Assert.Equal("one", after.Metadata.Annotations["gitops.example/revision"]);
        Assert.Equal(before.Metadata.ResourceVersion, after.Metadata.ResourceVersion);
        Assert.Equal(pvc.Metadata.ResourceVersion, (await client.GetAsync<V1PersistentVolumeClaim>(new(t.Namespace, t.Names.Pvc(member)))).Metadata.ResourceVersion);
        Assert.Equal(service.Metadata.ResourceVersion, (await client.GetAsync<V1Service>(new(t.Namespace, t.Names.Peers))).Metadata.ResourceVersion);
        Assert.Equal(secret.Metadata.ResourceVersion, (await client.GetAsync<V1Secret>(new(t.Namespace, t.Names.Acl))).Metadata.ResourceVersion);
        t.Tls.AutoReloadIntervalSeconds++;
        await projector.ApplyMemberAsync(member, InternalCredentialBundle.Generate(), ct);
        Assert.Equal(before.Metadata.ResourceVersion, (await client.GetAsync<V1Pod>(key)).Metadata.ResourceVersion);
        await Assert.ThrowsAsync<InvalidOperationException>(() => new WorkloadProjector(client, Target(cluster, "different")).ApplyMemberAsync(member, creds, ct));
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task OnlyRoleSyncMutatesExistingMemberAndPreservesStaticDrift(bool cluster, bool previouslyApplied)
    {
        var target = Target(cluster);
        var projector = new WorkloadProjector(client, target);
        var creds = InternalCredentialBundle.Generate();
        var member = new WorkloadMember(MemberRole.Primary, 0, 1, cluster ? 0 : null);
        var key = new NamespacedName(target.Namespace, target.Names.Pod(member));
        ManagedConfig Render() => cluster ? ValkeyConfigRenderer.RenderCluster(target.Cluster!, member.Tier, creds)
            : ValkeyConfigRenderer.RenderSentinelData(target.Sentinel!, member.Tier, creds);
        if (previouslyApplied)
            await client.ApplyAsync(PodBuilder.Build(target, member, Render()), new() { FieldManager = target.FieldManager }, ct);
        else
            await projector.ApplyMemberAsync(member, creds, ct);
        var before = await client.GetAsync<V1Pod>(key);
        var hash = before.Metadata.Annotations[WorkloadLabels.StaticConfigHash];
        var spec = KubeJsonSerializer.Serialize(before.Spec);
        Assert.NotEmpty(before.Spec.Containers);

        target.Tls.Enabled = false;
        target.Metrics.Enabled = true;
        Assert.NotEqual(hash, Render().StaticHash);
        await projector.ApplyMemberAsync(member, creds, ct);
        var unchanged = await client.GetAsync<V1Pod>(key);
        Assert.Equal(before.Metadata.ResourceVersion, unchanged.Metadata.ResourceVersion);
        Assert.Equal(hash, unchanged.Metadata.Annotations[WorkloadLabels.StaticConfigHash]);
        Assert.Equal(spec, KubeJsonSerializer.Serialize(unchanged.Spec));

        var replica = member with { Role = MemberRole.Replica };
        await projector.SyncMemberRoleLabelAsync(replica, ct);
        var updated = await client.GetAsync<V1Pod>(key);
        Assert.Equal("replica", updated.Metadata.Labels[WorkloadLabels.Role]);
        Assert.Equal(target.Uid, updated.Metadata.Labels[WorkloadLabels.TargetUid]);
        Assert.Equal(hash, updated.Metadata.Annotations[WorkloadLabels.StaticConfigHash]);
        Assert.NotEmpty(updated.Spec.Containers);
        Assert.Equal(spec, KubeJsonSerializer.Serialize(updated.Spec));
        await projector.SyncMemberRoleLabelAsync(replica, ct);
        await projector.ApplyMemberAsync(member, creds, ct);
        Assert.Equal(updated.Metadata.ResourceVersion, (await client.GetAsync<V1Pod>(key)).Metadata.ResourceVersion);
    }

    [Fact]
    public async Task ForeignPodCannotBeAdoptedOrRelabeledEvenWithOwnedClaim()
    {
        var target = Target();
        var projector = new WorkloadProjector(client, target);
        var member = new WorkloadMember(MemberRole.Primary, 0, 1, 0);
        var key = new NamespacedName(target.Namespace, target.Names.Pod(member));
        var pod = new V1Pod
        {
            Metadata = new()
            {
                Name = key.Name,
                NamespaceProperty = key.Namespace,
                Labels = new Dictionary<string, string> { [WorkloadLabels.TargetUid] = "foreign" }
            }
        };
        await client.CreateAsync(pod);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            projector.ApplyMemberAsync(member, InternalCredentialBundle.Generate(), ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => projector.SyncMemberRoleLabelAsync(member, ct));
        Assert.Equal(pod.Metadata.ResourceVersion, (await client.GetAsync<V1Pod>(key)).Metadata.ResourceVersion);
    }

    [Fact]
    public async Task VoterCanMountConfigAfterBootstrapIsRemoved()
    {
        var target = Target(false);
        var projector = new WorkloadProjector(client, target);
        var member = new WorkloadMember(MemberRole.Sentinel, 0, 1);
        var creds = InternalCredentialBundle.Generate();
        var key = new NamespacedName(target.Namespace, target.Names.Acl);
        await projector.ApplyFilesAsync(creds, [], IPAddress.Loopback, ct);
        await projector.ApplyMemberAsync(member, creds, ct);
        Assert.Contains("sentinel-bootstrap.conf", (await client.GetAsync<V1Secret>(key)).Data.Keys);
        await projector.ApplyFilesAsync(creds, [], null, ct);
        var secret = await client.GetAsync<V1Secret>(key);
        Assert.DoesNotContain("sentinel-bootstrap.conf", secret.Data.Keys);
        Assert.Contains("sentinel-users.acl", secret.Data.Keys);
        var pod = await client.GetAsync<V1Pod>(new(target.Namespace, target.Names.Pod(member)));
        var config = pod.Spec.Volumes.Single(v => v.Name == "config").Projected;
        var projection = config.Sources.Single(s => s.Secret != null).Secret;
        Assert.Equal(key.Name, projection.Name);
        Assert.True(projection.Optional);
        Assert.Equal("sentinel-bootstrap.conf", Assert.Single(projection.Items).Key);
    }

    [Theory]
    [InlineData(PvcCleanupReason.Replaced)]
    [InlineData(PvcCleanupReason.Scaled)]
    [InlineData(PvcCleanupReason.Deleted)]
    public async Task ClaimsRequireExplicitPolicyAndUid(PvcCleanupReason reason)
    {
        var t = Target();
        var member = new WorkloadMember(MemberRole.Primary, 0, 1, 0);
        var claim = PvcBuilder.Build(t, member);
        Assert.Null(claim.Metadata!.OwnerReferences);
        await new WorkloadProjector(client, t).ApplyAsync(claim, ct);
        var stored = await client.GetAsync<V1PersistentVolumeClaim>(new(t.Namespace, claim.Name!));
        var policy = t.Cluster!.Storage.RetentionPolicy;
        Task<PvcCleanupResult> Delete(string uid) => PvcRetentionGuard.DeletePvcIfPolicyAllowsAsync(client, t.Namespace, claim.Name!, uid, policy, reason, ct);
        Assert.Equal(PvcCleanupResult.Retained, await Delete(stored.Metadata.Uid));
        switch (reason)
        {
            case PvcCleanupReason.Replaced: policy.WhenReplaced = "Delete"; break;
            case PvcCleanupReason.Scaled: policy.WhenScaled = "Delete"; break;
            case PvcCleanupReason.Deleted: policy.WhenDeleted = "Delete"; break;
        }
        var refs = PvcBuilder.Build(t, member).Metadata!.OwnerReferences;
        if (reason == PvcCleanupReason.Deleted) Assert.False(Assert.Single(refs!).Controller);
        else Assert.Null(refs);
        Assert.Equal(PvcCleanupResult.UidMismatch, await Delete("foreign"));
        Assert.Equal(PvcCleanupResult.Deleted, await Delete(stored.Metadata.Uid));
        Assert.Equal(PvcCleanupResult.AlreadyGone, await Delete(stored.Metadata.Uid));
    }

    [Fact]
    public async Task EvictionsRespectPodUid()
    {
        var pod = new V1Pod { Metadata = new() { Name = "member", NamespaceProperty = "ns" } };
        await client.CreateAsync(pod);
        Task<EvictionResult> Evict(string uid) => EvictionHelper.EvictPodAsync(client, "ns", "member", uid, ct);
        Assert.Equal(EvictionResult.UidMismatch, await Evict("other"));
        Assert.Equal(EvictionResult.Evicted, await Evict(pod.Metadata.Uid));
        Assert.Equal(EvictionResult.AlreadyGone, await Evict(pod.Metadata.Uid));
    }

    private sealed class Denied(HttpStatusCode code) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Assert.Equal(HttpMethod.Post, request.Method);
            Assert.EndsWith("/pods/member/eviction", request.RequestUri!.AbsolutePath);
            return Task.FromResult(new HttpResponseMessage(code)
            {
                Content = new StringContent(code == HttpStatusCode.UnprocessableEntity
                    ? """{"kind":"Status","apiVersion":"v1","code":422,"reason":"Invalid","message":"UID precondition failed"}"""
                    : """{"kind":"Status","apiVersion":"v1","code":429,"reason":"TooManyRequests","message":"PDB"}""", Encoding.UTF8, "application/json")
            });
        }
    }

    [Theory]
    [InlineData(HttpStatusCode.TooManyRequests, EvictionResult.BlockedByPdb)]
    [InlineData(HttpStatusCode.UnprocessableEntity, EvictionResult.UidMismatch)]
    public async Task EvictionApiErrors(HttpStatusCode code, EvictionResult expected)
    {
        using var http = new HttpClient(new Denied(code));
        using var api = new KubernetesApiClient(http, new Uri("https://test.invalid"), restMapper: new Mapper(true));
        Assert.Equal(expected, await EvictionHelper.EvictPodAsync(api, "ns", "member", "uid", ct));
    }

    private sealed class Mapper(bool installed) : IRestMapper
    {
        public ValueTask<RestMapping?> TryMapAsync(GroupVersionKind gvk, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<RestMapping?>(installed ? new(gvk, new(gvk.Group, gvk.Version, gvk.Kind.ToLowerInvariant() + "s"), ResourceScope.Namespaced) : null);
        public ValueTask<RestMapping?> TryMapAsync(GroupVersionResource gvr, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public void Reset() { }
    }

    [Fact]
    public async Task OptionalCrdsAndOwnedMonitorCleanup()
    {
        var t = Target();
        t.Tls.IssuerRef = new() { Name = "issuer" };
        t.Metrics.Enabled = true;
        t.Metrics.ServiceMonitor = new() { Enabled = true, AdditionalLabels = new() { ["release"] = "prom" } };
        foreach (var mapper in new Mapper?[] { null, new(false) })
        {
            var missing = new EcosystemProjector(client, mapper);
            Assert.Equal(EcosystemProjectionStatus.CrdNotInstalled, await missing.ProjectCertificateAsync(t, ct));
            Assert.Equal(EcosystemProjectionStatus.CrdNotInstalled, await missing.ProjectServiceMonitorAsync(t, ct));
        }
        var projector = new EcosystemProjector(client, new Mapper(true));
        Assert.Equal(EcosystemProjectionStatus.Applied, await projector.ProjectCertificateAsync(t, ct));
        Assert.Equal(EcosystemProjectionStatus.Applied, await projector.ProjectServiceMonitorAsync(t, ct));
        var cert = Assert.Single(await client.ListAsync(EcosystemProjector.Certificate));
        Assert.Equal(t.Names.Tls, cert.Content["spec"]!["secretName"]!.GetValue<string>());
        var monitor = Assert.Single(await client.ListAsync(EcosystemProjector.ServiceMonitor));
        await projector.ProjectCertificateAsync(t, ct);
        await projector.ProjectServiceMonitorAsync(t, ct);
        Assert.Equal(cert.ResourceVersion, Assert.Single(await client.ListAsync(EcosystemProjector.Certificate)).ResourceVersion);
        Assert.Equal(monitor.ResourceVersion, Assert.Single(await client.ListAsync(EcosystemProjector.ServiceMonitor)).ResourceVersion);
        t.Metrics.ServiceMonitor.Interval = "60s";
        await projector.ProjectServiceMonitorAsync(t, ct);
        var updated = Assert.Single(await client.ListAsync(EcosystemProjector.ServiceMonitor));
        Assert.Equal("60s", updated.Content["spec"]!["endpoints"]![0]!["interval"]!.GetValue<string>());
        Assert.Equal("prom", monitor.Metadata.Labels["release"]);
        Assert.Equal("metrics", monitor.Content["spec"]!["endpoints"]![0]!["port"]!.GetValue<string>());
        Assert.Equal(EcosystemProjectionStatus.ForeignOwner, await projector.ProjectServiceMonitorAsync(Target(uid: "new"), ct));
        t.Metrics.ServiceMonitor.Enabled = false;
        Assert.Equal(EcosystemProjectionStatus.Deleted, await projector.ProjectServiceMonitorAsync(t, ct));
        Assert.Equal(EcosystemProjectionStatus.Disabled, await projector.ProjectServiceMonitorAsync(t, ct));
    }
}
