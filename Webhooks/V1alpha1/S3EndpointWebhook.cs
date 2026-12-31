using ControllerRuntime.Webhook;
using KubeMachinery.Schema;

namespace ValkeyCube.Webhooks.V1alpha1;

public abstract class S3EndpointWebhook<T, TSpec> : ICustomValidator<T>
    where T : CustomResource<TSpec>
    where TSpec : new()
{
    protected abstract string? InvalidEndpointField(TSpec spec);

    protected virtual void ValidateSpec(TSpec spec) { }

    private void Validate(T obj)
    {
        ArgumentNullException.ThrowIfNull(obj);
        ValidateSpec(obj.Spec);
        if (InvalidEndpointField(obj.Spec) is { } field)
            throw new InvalidOperationException(
                $"{field} must be an absolute HTTP or HTTPS URL without userinfo, query or fragment.");
    }

    public Task<IReadOnlyList<string>?> ValidateCreateAsync(T obj, CancellationToken cancellationToken = default)
    {
        Validate(obj);
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    public Task<IReadOnlyList<string>?> ValidateUpdateAsync(T oldObj, T newObj, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(oldObj);
        ArgumentNullException.ThrowIfNull(newObj);
        if (!ValkeyAdmissionRules.IsFinalizerUpdate(oldObj, newObj)) Validate(newObj);
        return Task.FromResult<IReadOnlyList<string>?>(null);
    }

    public Task<IReadOnlyList<string>?> ValidateDeleteAsync(T obj, CancellationToken cancellationToken = default) =>
        Task.FromResult<IReadOnlyList<string>?>(null);
}
