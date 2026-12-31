using ControllerRuntime.Webhook;
using KubeMachinery.Schema;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Webhooks.V1alpha1;
using Xunit;
using static ValkeyCube.Protocol.ValkeyToolContract;

namespace ValkeyCube.Tests.Webhooks.V1alpha1;

public sealed class S3EndpointWebhookTests
{
    private static ValkeyS3DestinationSpec S3(string? endpoint) => new() { Bucket = "store", Endpoint = endpoint };

    private static ValkeyBackup Backup(string? endpoint) => new()
    {
        Spec = new()
        {
            Method = ValkeyBackupMethods.Rdb,
            Destination = new() { S3 = S3(endpoint) }
        }
    };

    private static ValkeyScheduledBackup Schedule(string? endpoint) => new()
    {
        Spec = new()
        {
            Schedule = "0 2 * * *",
            Template = new()
            {
                Method = ValkeyBackupMethods.Rdb,
                Destination = new() { S3 = S3(endpoint) }
            }
        }
    };

    private static ValkeyRestore Restore(string? endpoint) => new()
    {
        Spec = new() { ExternalSource = new() { S3 = S3(endpoint), ManifestKey = "id/" + BackupManifestFileName } }
    };

    [Theory]
    [InlineData("https://user:private@store.example")]
    [InlineData("http://@store.example")]
    [InlineData("  https://@store.example")]
    [InlineData("https://store.example/path?key=private")]
    [InlineData("https://store.example?")]
    [InlineData("https://store.example/#private")]
    [InlineData("https://store.example/#")]
    [InlineData("ftp://store.example")]
    [InlineData("store.example")]
    [InlineData("")]
    public async Task RejectInvalidEndpointOnCreateAndUpdate(string endpoint)
    {
        async Task Reject<T>(ICustomValidator<T> webhook, T valid, T invalid, string field) where T : CustomResource
        {
            var create = await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateCreateAsync(invalid));
            var update = await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateUpdateAsync(valid, invalid));
            Assert.Contains(field, create.Message);
            Assert.DoesNotContain("private", create.Message);
            Assert.Equal(create.Message, update.Message);
        }

        await Reject(new ValkeyBackupWebhook(), Backup(null), Backup(endpoint), "spec.destination.s3.endpoint");
        await Reject(new ValkeyScheduledBackupWebhook(), Schedule(null), Schedule(endpoint), "spec.template.destination.s3.endpoint");
        await Reject(new ValkeyRestoreWebhook(), Restore(null), Restore(endpoint), "spec.externalSource.s3.endpoint");
    }

    [Theory]
    [InlineData(null)]
    [InlineData("http://localhost:9000")]
    [InlineData("https://store.example/path")]
    public async Task ValidEndpointsAndBackupReferencesAreAllowed(string? endpoint)
    {
        await new ValkeyBackupWebhook().ValidateCreateAsync(Backup(endpoint));
        await new ValkeyScheduledBackupWebhook().ValidateUpdateAsync(Schedule(null), Schedule(endpoint));
        var webhook = new ValkeyRestoreWebhook();
        await webhook.ValidateCreateAsync(Restore(endpoint));
        var reference = new ValkeyRestore { Spec = new() { BackupName = "backup" } };
        await webhook.ValidateCreateAsync(reference);
        await webhook.ValidateUpdateAsync(reference, reference.DeepCopy());
    }

    [Fact]
    public async Task FinalizersCanChangeOnHistoricalObjectsWithoutAllowingNewInvalidValues()
    {
        static async Task Check<T>(ICustomValidator<T> webhook, Func<string, T> resource) where T : CustomResource
        {
            var before = resource("ftp://legacy");
            var after = resource("ftp://legacy");
            before.Metadata.Finalizers = ["example.org/cleanup"];
            await webhook.ValidateUpdateAsync(after, before);
            before.Metadata.DeletionTimestamp = after.Metadata.DeletionTimestamp = DateTime.UtcNow;
            await webhook.ValidateUpdateAsync(before, after);
            var changed = resource("ftp://changed");
            changed.Metadata.DeletionTimestamp = before.Metadata.DeletionTimestamp;
            await Assert.ThrowsAsync<InvalidOperationException>(() => webhook.ValidateUpdateAsync(before, changed));
            await webhook.ValidateDeleteAsync(before);
        }

        await Check(new ValkeyBackupWebhook(), endpoint => Backup(endpoint));
        await Check(new ValkeyScheduledBackupWebhook(), endpoint => Schedule(endpoint));
        await Check(new ValkeyRestoreWebhook(), Restore);
    }
}
