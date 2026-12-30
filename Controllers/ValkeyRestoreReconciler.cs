/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/using ControllerRuntime;
using ControllerRuntime.Client;
using ControllerRuntime.Manager;
using ControllerRuntime.Reconcile;
using KubeMachinery.Annotations;
using KubeMachinery.Meta;
using KubeMachinery.Schema;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace ValkeyCube.Controllers;

using ValkeyRestore = global::ValkeyCube.Api.V1alpha1.ValkeyRestore;

/// <summary>
/// Reconciles <see cref="ValkeyRestore"/> objects.
/// </summary>
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyrestores"], Verbs = ["get", "list", "watch", "create", "update", "patch", "delete"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyrestores/status"], Verbs = ["get", "update", "patch"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyrestores/finalizers"], Verbs = ["update"])]
public sealed class ValkeyRestoreReconciler : IReconciler
{
    private readonly IKubeClient _client;
    private readonly Scheme _scheme;
    private readonly ILogger<ValkeyRestoreReconciler> _logger;

    public ValkeyRestoreReconciler(
        IKubeClient client,
        Scheme scheme,
        ILogger<ValkeyRestoreReconciler>? logger = null)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _scheme = scheme ?? throw new ArgumentNullException(nameof(scheme));
        _logger = logger ?? NullLogger<ValkeyRestoreReconciler>.Instance;
    }

    public async Task<ReconcileResult> ReconcileAsync(
        ReconcileRequest request,
        CancellationToken cancellationToken = default)
    {
        ValkeyRestore resource;
        try
        {
            resource = await _client.GetAsync<ValkeyRestore>(request.NamespacedName, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (KubeErrorHelper.IsNotFound(ex))
        {
            _logger.LogInformation("ValkeyRestore {Key} not found; ignoring since object must be deleted.", request.NamespacedName);
            return ReconcileResult.Empty;
        }

        _logger.LogInformation("Reconciling ValkeyRestore {Key}", NamespacedName.FromObject(resource));

        // TODO(user): your logic here
        _ = _scheme;

        return ReconcileResult.Empty;
    }

    public void SetupWithManager(IManager mgr)
    {
        ArgumentNullException.ThrowIfNull(mgr);

        Ctrl.NewControllerManagedBy(mgr)
            .For<ValkeyRestore>()
            .Named("valkeyrestore")
            .Complete(this);
    }
}