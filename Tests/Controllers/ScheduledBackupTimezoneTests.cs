using ControllerRuntime.Reconcile;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Controllers;
using Xunit;
using static ValkeyCube.Tests.Controllers.PeripheralFixture;

namespace ValkeyCube.Tests.Controllers;

[Collection("Peripheral controllers")]
public sealed class ScheduledBackupTimezoneTests
{
    [Theory]
    [InlineData("Asia/Shanghai", "2026-01-01T18:00Z")]
    [InlineData("America/New_York", "2026-01-01T07:00Z")]
    public void DailyBackupUsesLocalTime(string timezone, string expectedUtc)
    {
        var schedule = new CronSchedule("0 2 * * *", timezone);
        var start = DateTimeOffset.Parse("2026-01-01T00:00Z");
        var due = DateTimeOffset.Parse(expectedUtc);
        Assert.Equal(due, schedule.Next(start));
        Assert.Equal(due, schedule.Latest(due, start));
    }

    [Theory]
    [InlineData("60 * * * *", "Asia/Shanghai", "InvalidSchedule", "spec.schedule")]
    [InlineData("0 0 31 2 *", "UTC", "InvalidSchedule", "spec.schedule")]
    [InlineData("0 2 * * *", "invalid/zone", "UnknownTimezone", "spec.timezone: Cannot load 'invalid/zone'")]
    public async Task InvalidInputIdentifiesTheFieldAndStopsScheduling(
        string expression, string timezone, string reason, string message)
    {
        using var f = new PeripheralFixture();
        await f.Client.CreateAsync(new ValkeyScheduledBackup
        {
            Metadata = Meta("daily"),
            Spec = new()
            {
                TargetRef = Target(),
                Schedule = expression,
                Timezone = timezone,
                Template = new() { Destination = NewBackup().Spec!.Destination }
            }
        });

        Assert.Equal(ReconcileResult.Empty, await f.Run(f.Schedule, "daily"));
        var parent = await f.Read<ValkeyScheduledBackup>("daily");
        var degraded = Assert.Single(parent.Status!.Conditions!, c => c.Type == "Degraded");
        Assert.Equal("True", degraded.Status);
        Assert.Equal(reason, degraded.Reason);
        Assert.Contains(message, degraded.Message);

        await f.Run(f.Schedule, "daily");
        Assert.Equal(parent.Metadata.ResourceVersion, (await f.Read<ValkeyScheduledBackup>("daily")).Metadata.ResourceVersion);
        Assert.Contains(reason, Assert.Single(f.F.Events.Events).ToString());
        Assert.Empty(await f.Client.ListAsync<ValkeyBackup>());
    }
}
