using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;
using static ValkeyCube.Planning.PlanBlockKind;

namespace ValkeyCube.Tests.Planning;

public class DriftTests
{
    [Fact]
    public void RollingOrderUsesFreshObservationAndRetainsVolumes()
    {
        var spec = new ValkeyClusterSpec { ReadersPerShard = 1 };
        PlanDecision Next(bool reader = false, bool replica = false, bool syncing = false, bool switched = false) =>
            Plan(Cluster(readers: 3, promotedShard: switched ? 0 : null, edit: m =>
                (m with
                {
                    ImageDrifted = m.Tier == MemberTier.Reader && reader,
                    StaticConfigDrifted = m is { Tier: MemberTier.Core, ShardId: 0 } && (m.MemberId == 0 || replica)
                }).With(m.Runtime() with { SyncInProgress = m.MemberId == 1 && syncing })), spec);
        void Restart(PlanDecision decision, string name)
        {
            var plan = Execute(decision, "RollingUpgrade");
            var evict = plan.Single<EvictMemberPodStep>();
            Assert.Equal(name, evict.MemberName);
            Assert.Null(evict.PvcTransition);
            var member = Assert.Single(plan.DesiredMembers, m => m.Name == name);
            Assert.Equal(1, member.Incarnation);
            Assert.Equal(member.PvcName, evict.PvcName);
            Assert.Equal(member.PvcUid, evict.ExpectedPvcUid);
        }
        Restart(Next(reader: true, replica: true), "db-vkc-r2");
        Restart(Next(replica: true), "db-vkc-s0-1");
        Blocked(Next(syncing: true), AwaitingPodReadiness);
        var switchStep = Execute(Next(), "RollingUpgrade").Single<ControlledClusterFailoverStep>();
        Assert.Equal("db-vkc-s0-1", switchStep.TargetReplicaMember);
        Restart(Next(switched: true), "db-vkc-s0-0");
    }

    [Fact]
    public void SentinelVoterRestartNeedsRemainingQuorum()
    {
        ObservedSentinelTopology Snapshot(bool tilt) => Sentinel(edit: m => m.Tier != MemberTier.Sentinel ? m :
            (m with { PodTemplateDrifted = true }).With(m.Runtime() with
            {
                Vote = m.Runtime().Vote! with { Tilt = tilt && m.MemberId == 2 }
            }));
        Blocked(Plan(Snapshot(true)), AwaitingPodReadiness);
        Assert.Null(Execute(Plan(Snapshot(false)), "RollingUpgrade").Single<EvictMemberPodStep>().PvcTransition);
        var upgrade = Sentinel(edit: m => m with { ImageDrifted = m.Runtime().Role == ObservedNodeRole.Primary });
        Execute(Plan(upgrade), "RollingUpgrade").Single<ControlledSentinelFailoverStep>();
    }

    [Fact]
    public void DynamicResetAndSentinelParameterUpdateAreSortedAndModeSpecific()
    {
        var reset = ValkeyConfigSchema.AllowedDataDirectives["maxclients"].DefaultValue92;
        ObservedMember Edit(ObservedMember m) => m.MemberId != 0 || m.ShardId > 0 ? m :
            m.With(m.Runtime() with
            {
                DynamicConfigDrift = m.Tier == MemberTier.Sentinel
                    ? new Dictionary<string, ConfigDriftEntry> { ["quorum"] = new("1", "2") }
                    : new Dictionary<string, ConfigDriftEntry> { ["timeout"] = new("1", "0"), ["maxclients"] = new("42", reset) }
            });
        var spec = new ValkeyClusterSpec { Config = new() { ["MAXCLIENTS"] = "10000" } };
        var cluster = Execute(Plan(Cluster(edit: Edit), spec), "ConfigSync").Single<DynamicConfigSetStep>();
        Assert.False(cluster.RewriteConfig);
        Assert.Equal(KeyValuePair.Create("maxclients", "10000"), cluster.Directives[0]);
        var sentinel = Execute(Plan(Sentinel(edit: Edit)), "ConfigSync");
        Assert.Equal(KeyValuePair.Create("timeout", "0"), Assert.Single(sentinel.Single<DynamicConfigSetStep>().Directives));
        Assert.True(sentinel.Single<DynamicConfigSetStep>().RewriteConfig);
        Assert.True(sentinel.Single<SentinelSetStep>().FlushConfig);
    }

    [Fact]
    public void AclReloadAndSecondaryRetirementRequireLivePrimaryCredentials()
    {
        var policy = new PlanningPolicyContext { OperatorSecondaryPasswordActive = true };
        Assert.False(Assert.IsType<PlanDecision.NoOp>(Plan(Cluster())).CanRetireOperatorSecondaryPassword);
        Assert.True(Assert.IsType<PlanDecision.NoOp>(Plan(Cluster(), policy: policy)).CanRetireOperatorSecondaryPassword);
        var snapshot = Cluster(edit: m => m.ShardId == 1 && m.MemberId == 1 ? m.With(m.Runtime() with
        {
            AclDrifted = true,
            OperatorCredentialUsed = OperatorCredentialUsed.Secondary
        }) : m);
        var acl = Execute(Plan(snapshot, policy: policy), "AclSync");
        Assert.False(acl.CanRetireOperatorSecondaryPassword);
        Assert.IsType<ProjectFilesStep>(acl.Steps[0]);
        Assert.Equal("db-vkc-s1-1", acl.Single<AclLoadStep>().TargetMember);
        var missing = Execute(Plan(Cluster(), policy: policy with { ConfigMapMissing = true }), "AclSync");
        Assert.Equal(6, missing.Steps.OfType<AclLoadStep>().Count());
        var scale = Execute(Plan(Cluster(), new() { ReadersPerShard = 1 }, policy), "ReaderScale");
        Assert.False(scale.CanRetireOperatorSecondaryPassword);
    }

    [Fact]
    public void TlsReloadHonorsGraceAndZeroInterval()
    {
        var snapshot = Cluster(edit: m => m.MemberId == 1 ? m.With(m.Runtime() with { TlsRotationStatus = TlsRotationStatus.PendingReload }) : m);
        var policy = new PlanningPolicyContext { TlsPendingSince = Now.AddSeconds(-59) };
        Assert.Equal(TimeSpan.FromSeconds(1), Blocked(Plan(snapshot, policy: policy), Stabilizing).RequeueAfter);
        Execute(Plan(snapshot, policy: policy with { TlsPendingSince = Now.AddSeconds(-60) }), "RollingUpgrade");
        Execute(Plan(snapshot, new() { Tls = new() { AutoReloadIntervalSeconds = 0 } }), "RollingUpgrade");
    }
}
