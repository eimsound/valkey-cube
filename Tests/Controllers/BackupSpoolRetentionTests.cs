using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using Xunit;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class BackupSpoolRetentionTests
{
    [Fact]
    public async Task CompletedBackupRetainsJobWithPodScopedClaimUntilRecordDeletionByDefault()
    {
        using var f = new PeripheralFixture();
        await f.F.Bootstrap();
        var backup = PeripheralFixture.NewBackup();
        backup.Spec!.Destination.Spool = new() { StorageType = "EphemeralPvc", StorageClassName = "fast" };
        await f.Client.CreateAsync(backup);
        var name = backup.Metadata.Name;
        await f.Run(f.Backup, name, 3);
        var job = Assert.Single(await f.Client.ListAsync<V1Job>());
        Assert.Null(job.Spec.TtlSecondsAfterFinished);
        var spool = Assert.Single(job.Spec.Template.Spec.Volumes, v => v.Name == "spool");
        var claim = spool.Ephemeral.VolumeClaimTemplate.Spec;
        Assert.Equal(ValkeyAccessModes.ReadWriteOncePod, Assert.Single(claim.AccessModes));

        f.SourceUid = backup.Metadata.Uid;
        job.Status = new() { Succeeded = 1 };
        await f.Client.Status().UpdateAsync(job);
        await f.Run(f.Backup, name, 2);
        var completed = await f.Read<ValkeyBackup>(name);
        Assert.Equal("Succeeded", completed.Status!.Phase);
        Assert.Equal(job.Metadata.Uid, Assert.Single(await f.Client.ListAsync<V1Job>()).Metadata.Uid);

        await f.Client.DeleteAsync(completed);
        await f.Run(f.Backup, name);
        Assert.Empty(await f.Client.ListAsync<V1Job>());
        Assert.Empty(f.Deleted);
    }
}
