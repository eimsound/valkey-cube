using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Planning;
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
        var before = Cluster(readers: 1);
        var plan = Execute(Plan(before), "ReaderScale");
        var step = Assert.IsType<ProjectInfrastructureStep>(plan.Steps[0]);
        var status = new ValkeyClusterStatus
        {
            ReadReplicas = 0,
            Operation = new() { Phase = "Verifying", Kind = "ReaderScale", CurrentStepId = step.StepId }
        };
        var after = Cluster();
        PlanDecision Verify(bool? matches) => Plan(after with { Artifacts = Artifacts with { ServiceSelectorsMatch = matches } },
            status: status, policy: new() { DispatchedStep = step });
        Blocked(Verify(null), PlanBlockKind.DispatchedOperationInFlight);
        Blocked(Verify(false), PlanBlockKind.DispatchedOperationInFlight);
        Assert.IsType<PlanDecision.NoOp>(Verify(true));
    }
}
