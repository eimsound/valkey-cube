using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
using ValkeyCube.Workloads;
using Xunit;
using static ValkeyCube.Tests.Planning.Topology;

namespace ValkeyCube.Tests.Planning;

public class ScaleRepairTests
{
    [Fact]
    public void BlockedDrainCanRaiseMaxmemoryButCannotSpendItUntilObserved()
    {
        var spec = new ValkeyClusterSpec { Config = new() { ["maxmemory"] = "1mb" } };
        ObservedClusterTopology View(long max, bool drift)
        {
            var snapshot = Cluster(4, edit: m => m.With(m.Runtime() with
            {
                Memory = new(100, 150, max),
                DynamicConfigDrift = drift ? new Dictionary<string, ConfigDriftEntry>
                {
                    ["maxmemory"] = new("200", "1mb"),
                    ["timeout"] = new("1", "0")
                } : new Dictionary<string, ConfigDriftEntry>()
            }));
            return snapshot with { Shards = snapshot.Shards.Take(3).ToArray(), Orphans = snapshot.Shards.Last().Members };
        }
        var repair = Execute(Plan(View(200, true), spec), "ConfigSync");
        Assert.IsType<ProjectFilesStep>(repair.Steps[0]);
        Assert.All(repair.Steps.Skip(1), step => Assert.Equal(KeyValuePair.Create("maxmemory", "1mb"),
            Assert.Single(Assert.IsType<DynamicConfigSetStep>(step).Directives)));
        Blocked(Plan(View(200, false), spec), PlanBlockKind.MemoryCeilingExceeded);
        Assert.NotEmpty(Execute(Plan(View(1048576, false), spec), "ShardScaleIn").Steps.OfType<ClusterMigrateSlotsStep>());
    }

    [Fact]
    public void DelegatedScaleRequiresFreshSelectorEvidence()
    {
        var before = Cluster() with
        {
            Orphans = Cluster(readers: 1).Readers,
            Artifacts = Artifacts with { ServiceSelectors = new(true, MemberRole.Reader) }
        };
        var plan = Execute(Plan(before), "ReaderScale");
        var step = Assert.IsType<ProjectInfrastructureStep>(Assert.Single(plan.Steps));
        Assert.Equal(MemberRole.Replica, step.ReadRole);
        var status = new ValkeyClusterStatus
        {
            CurrentReaders = 0,
            Operation = new() { Phase = "Verifying", Kind = "ReaderScale", CurrentStepId = step.StepId }
        };
        var after = Cluster();
        PlanDecision Verify(ObservedServiceSelectors? selectors) => Plan(after with
        {
            Artifacts = Artifacts with { ServiceSelectors = selectors }
        }, status: status, policy: new() { DispatchedStep = step });
        Blocked(Verify(null), PlanBlockKind.DispatchedOperationInFlight);
        Blocked(Verify(new(true, MemberRole.Reader)), PlanBlockKind.DispatchedOperationInFlight);
        Blocked(Verify(new(false, MemberRole.Replica)), PlanBlockKind.DispatchedOperationInFlight);
        Assert.IsType<PlanDecision.NoOp>(Verify(new(true, MemberRole.Replica)));
    }
}
