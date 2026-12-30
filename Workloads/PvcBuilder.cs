using KubeMachinery.Apply.Builtins.Core.V1;
using ValkeyCube.Api.V1alpha1;

namespace ValkeyCube.Workloads;

public static class PvcBuilder
{
    public static PersistentVolumeClaimApplyConfiguration Build(WorkloadTarget target, WorkloadMember member)
    {
        var storage = target.Storage(member.Tier);
        var claim = PersistentVolumeClaimApplyConfiguration.Create(target.Names.Pvc(member), target.Namespace)
            .WithLabels(WorkloadLabels.Member(target, member, pod: false))
            .WithSpec(new()
            {
                AccessModes = [storage.AccessMode],
                StorageClassName = storage.StorageClassName,
                Resources = new() { Requests = new() { ["storage"] = new(storage.Size) } }
            });
        if (storage.RetentionPolicy.WhenDeleted == ValkeyRetentionPolicies.Delete)
            claim.WithOwnerReferences(target.Owner(controller: false));
        return claim;
    }
}
