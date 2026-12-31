using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using Xunit;
using k8s.Models;
using static ValkeyCube.Tests.Controllers.PeripheralFixture;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class ValkeyScheduledBackupReconcilerTests
{
    [Fact]
    public void CronUsesNamedFieldsStepsListsAndVixieDays()
    {
        var cron = new CronSchedule("1-20/3,45 */2 13 JAN-MAR,DEC MON,7");
        Assert.True(cron.Matches(DateTimeOffset.Parse("2026-01-13T02:04Z")));
        Assert.True(cron.Matches(DateTimeOffset.Parse("2026-01-05T00:45Z")));
        Assert.True(cron.Matches(DateTimeOffset.Parse("2026-01-04T00:01Z")));
        Assert.False(cron.Matches(DateTimeOffset.Parse("2026-01-04T01:01Z")));
        Assert.False(cron.Matches(DateTimeOffset.Parse("2026-04-13T02:04Z")));
        Assert.False(new CronSchedule("0 0 * * SUN").Matches(DateTimeOffset.Parse("2026-01-05T00:00Z")));
        Assert.True(new CronSchedule("0 0 1 * *").Matches(DateTimeOffset.Parse("2026-01-01T00:00Z")));
        Assert.Throws<FormatException>(() => new CronSchedule("*/0 * * * *"));
        Assert.Throws<FormatException>(() => new CronSchedule("60 * * * *"));
        Assert.Throws<FormatException>(() => new CronSchedule("0 0 * *"));
    }

    [Fact]
    public void DstGapAndFoldUseDistinctUtcInstants()
    {
        var gap = new CronSchedule("30 2 * * *", "America/New_York");
        Assert.Equal(DateTimeOffset.Parse("2026-03-09T06:30Z"), gap.Next(DateTimeOffset.Parse("2026-03-08T05:00Z")));
        var fold = new CronSchedule("30 1 * * *", "America/New_York");
        var first = fold.Next(DateTimeOffset.Parse("2026-11-01T05:00Z"));
        Assert.Equal(DateTimeOffset.Parse("2026-11-01T05:30Z"), first);
        Assert.True(fold.Matches(first));
        Assert.False(fold.Matches(first.AddHours(1)));
        Assert.Equal(first, fold.Latest(first.AddHours(1), first.AddMinutes(-1)));
        Assert.Null(fold.Latest(first.AddHours(1), first));
        Assert.Equal(DateTimeOffset.Parse("2026-11-02T06:30Z"), fold.Next(first));
    }

    private static async Task<ValkeyScheduledBackup> Create(PeripheralFixture f, string policy = "Skip", bool suspend = false)
    {
        var parent = new ValkeyScheduledBackup
        {
            Metadata = Meta("daily"),
            Spec = new()
            {
                TargetRef = Target(),
                Schedule = "*/5 * * * *",
                MissedRunPolicy = policy,
                Suspend = suspend,
                RetentionCount = 1,
                Template = new() { Destination = NewBackup().Spec!.Destination }
            }
        };
        await f.Client.CreateAsync(parent);
        parent.Status = new() { LastScheduledTime = f.Clock.GetUtcNow().UtcDateTime };
        await f.Client.Status().UpdateAsync(parent);
        await f.Run(f.Schedule, "daily");
        return await f.Read<ValkeyScheduledBackup>("daily");
    }

    [Theory]
    [InlineData(300, "Skip", true)]
    [InlineData(359, "Skip", true)]
    [InlineData(360, "Skip", false)]
    [InlineData(360, "RunOnce", true)]
    [InlineData(1020, "Skip", false)]
    [InlineData(1020, "RunOnce", true)]
    [InlineData(920, "Skip", true)]
    public async Task SingleLatestChildAndForbid(int elapsed, string policy, bool create)
    {
        using var f = new PeripheralFixture();
        var parent = await Create(f, policy);
        f.Clock.Advance(elapsed);
        var result = await f.Run(f.Schedule, "daily");
        var current = await f.Read<ValkeyScheduledBackup>("daily");
        Assert.Equal(TimeSpan.FromSeconds(300 - elapsed % 300), result.RequeueAfter);
        Assert.Equal(f.Clock.GetUtcNow().AddSeconds(-(elapsed % 300)).UtcDateTime, current.Status!.LastScheduledTime);
        var children = await f.Client.ListAsync<ValkeyBackup>();
        if (!create)
        {
            Assert.Empty(children);
            Assert.Contains(f.F.Events.Events, e => e.ToString()!.Contains("MissedRunsSkipped"));
            return;
        }
        var child = Assert.Single(children);
        Assert.Equal(parent.Metadata.Uid, Assert.Single(child.Metadata.OwnerReferences).Uid);
        Assert.Equal("store", child.Spec!.Destination.S3!.Bucket);
        Assert.Equal(child.Metadata.Name, current.Status.ActiveBackupName);
        f.Clock.Advance(600);
        await f.Run(f.Schedule, "daily", 2);
        Assert.Single(await f.Client.ListAsync<ValkeyBackup>());
        var stable = await f.Read<ValkeyScheduledBackup>("daily");
        await f.Run(f.Schedule, "daily");
        Assert.Equal(stable.Metadata.ResourceVersion, (await f.Read<ValkeyScheduledBackup>("daily")).Metadata.ResourceVersion);
    }

    [Theory]
    [InlineData("Succeeded")]
    [InlineData("Failed")]
    public async Task TerminalChildClearsActiveBackupName(string phase)
    {
        using var f = new PeripheralFixture();
        await Create(f);
        f.Clock.Advance(300);
        await f.Run(f.Schedule, "daily");
        var child = Assert.Single(await f.Client.ListAsync<ValkeyBackup>());
        Assert.Equal(child.Metadata.Name, (await f.Read<ValkeyScheduledBackup>("daily")).Status!.ActiveBackupName);
        child.Status = new() { Phase = phase, CompletedAt = f.Clock.GetUtcNow().UtcDateTime };
        await f.Client.Status().UpdateAsync(child);
        await f.Run(f.Schedule, "daily");
        Assert.Null((await f.Read<ValkeyScheduledBackup>("daily")).Status!.ActiveBackupName);
    }

    [Fact]
    public async Task SuspendedPrunesOnlyOwnedTerminalBackupsAndTracksSuccess()
    {
        using var f = new PeripheralFixture();
        var parent = await Create(f, suspend: true);
        foreach (var name in new[] { "a", "b", "c", "foreign" })
        {
            var child = NewBackup(name);
            if (name != "foreign") child.Metadata.OwnerReferences = [new V1OwnerReference
                { Uid = parent.Metadata.Uid, Kind = parent.Kind, Name = "daily", ApiVersion = parent.ApiVersion, Controller = true }];
            await f.Client.CreateAsync(child);
            if (name == "c") continue;
            child.Status = new() { Phase = name == "a" ? "Failed" : "Succeeded", CompletedAt = f.Clock.GetUtcNow().UtcDateTime };
            await f.Client.Status().UpdateAsync(child);
        }
        f.Clock.Advance(300);
        await f.Run(f.Schedule, "daily");
        var status = (await f.Read<ValkeyScheduledBackup>("daily")).Status!;
        Assert.Contains(status.Conditions!, c => c.Type == "Suspended" && c.Status == "True");
        Assert.Equal("b", status.LastSuccessfulBackupName);
        Assert.Equal("c", status.ActiveBackupName);
        Assert.Equal(["a", "b", "c", "foreign"], (await f.Client.ListAsync<ValkeyBackup>()).Select(b => b.Metadata.Name).Order());
    }

    [Fact]
    public async Task RepeatedFailuresDoNotPruneLastSuccessOrActiveRestoreSource()
    {
        using var f = new PeripheralFixture();
        var parent = await Create(f, suspend: true);
        foreach (var i in Enumerable.Range(0, 9))
        {
            var child = NewBackup($"child-{i}");
            child.Metadata.OwnerReferences = [new() { Uid = parent.Metadata.Uid, Kind = parent.Kind,
                Name = "daily", ApiVersion = parent.ApiVersion, Controller = true }];
            await f.Client.CreateAsync(child);
            child.Status = new() { Phase = i < 2 ? "Succeeded" : "Failed", CompletedAt = f.Clock.GetUtcNow().UtcDateTime };
            await f.Client.Status().UpdateAsync(child);
            f.Clock.Advance(1);
        }
        await f.Client.CreateAsync(new ValkeyRestore { Metadata = Meta("restore"), Spec = new() { BackupName = "child-0" } });
        await f.Run(f.Schedule, "daily");
        Assert.Equal("child-1", (await f.Read<ValkeyScheduledBackup>("daily")).Status!.LastSuccessfulBackupName);
        Assert.Equal(["child-0", "child-1", "child-8"],
            (await f.Client.ListAsync<ValkeyBackup>()).Select(b => b.Metadata.Name).Order());
    }

    [Fact]
    public async Task InvalidZoneReportsCondition()
    {
        using var f = new PeripheralFixture();
        var parent = await Create(f);
        parent.Spec!.Timezone = "invalid/zone";
        await f.Client.UpdateAsync(parent);
        await f.Run(f.Schedule, "daily");
        Assert.Equal("UnknownTimezone", (await f.Read<ValkeyScheduledBackup>("daily")).Status!.Conditions![0].Reason);
    }
}
