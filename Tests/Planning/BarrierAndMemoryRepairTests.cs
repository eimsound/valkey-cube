using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Planning;

public class BarrierAndMemoryRepairTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void BlockedDrainCanRemoveAFiniteLimit(bool explicitZero)
    {
        var spec = new ValkeyClusterSpec();
        if (explicitZero) spec.Config = new() { ["maxmemory"] = "0" };
        var desired = spec.Config?.GetValueOrDefault("maxmemory") ??
            ValkeyConfigSchema.AllowedDataDirectives["maxmemory"].DefaultValue92;
        var view = Cluster(4, edit: m => m.With(m.Runtime() with
        {
            Memory = new(100, 150, 200),
            DynamicConfigDrift = new Dictionary<string, ConfigDriftEntry> { ["maxmemory"] = new("200", desired) }
        }));
        var repair = Execute(Plan(view with
        {
            Shards = view.Shards.Take(3).ToArray(),
            Orphans = view.Shards.Last().Members
        }, spec), "ConfigSync");
        Assert.IsType<ProjectFilesStep>(repair.Steps[0]);
        Assert.Equal(7, repair.Steps.Count);
        Assert.All(repair.Steps.Skip(1), step => Assert.Equal(KeyValuePair.Create("maxmemory", "0"),
            Assert.Single(Assert.IsType<DynamicConfigSetStep>(step).Directives)));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void BarrierIncludesServingChangesWithUnchangedRoles(bool backup)
    {
        var policy = backup ? new PlanningPolicyContext { ActiveBackupBarrierUid = "backup" }
            : new PlanningPolicyContext { ActiveRestoreBarrierUid = "restore" };
        var cluster = Cluster(edit: m => m.ShardId != 0 ? m : m.MemberId == 0
            ? m with { Serving = false }
            : m.With(m.Runtime() with { PrimaryLinkStatus = "down" }));
        var plan = Execute(Plan(cluster, policy: policy), "ConfigSync");
        Assert.Collection(plan.Steps,
            s => Assert.Equal((MemberRole.Replica, false), Label(s)),
            s => Assert.Equal((MemberRole.Primary, true), Label(s)));
        var sentinel = Sentinel(edit: m => m.Tier == MemberTier.Core && m.MemberId == 1 ? m with { Serving = false } : m);
        Assert.Equal((MemberRole.Replica, true), Label(Assert.Single(Execute(Plan(sentinel, policy: policy), "ConfigSync").Steps)));

        static (MemberRole, bool) Label(TransitionStep step)
        {
            var label = Assert.IsType<SyncRoleLabelStep>(step);
            return (label.Member.Role, label.Serving);
        }
    }
}
