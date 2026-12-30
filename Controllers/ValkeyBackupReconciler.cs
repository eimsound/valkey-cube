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

using ValkeyBackup = global::ValkeyCube.Api.V1alpha1.ValkeyBackup;

/// <summary>
/// Reconciles <see cref="ValkeyBackup"/> objects.
/// </summary>
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeybackups"], Verbs = ["get", "list", "watch", "create", "update", "patch", "delete"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeybackups/status"], Verbs = ["get", "update", "patch"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeybackups/finalizers"], Verbs = ["update"])]
public sealed class ValkeyBackupReconciler : IReconciler
{
    private readonly IKubeClient _client;
    private readonly Scheme _scheme;
    private readonly ILogger<ValkeyBackupReconciler> _logger;

    public ValkeyBackupReconciler(
        IKubeClient client,
        Scheme scheme,
        ILogger<ValkeyBackupReconciler>? logger = null)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _scheme = scheme ?? throw new ArgumentNullException(nameof(scheme));
        _logger = logger ?? NullLogger<ValkeyBackupReconciler>.Instance;
    }

    public async Task<ReconcileResult> ReconcileAsync(
        ReconcileRequest request,
        CancellationToken cancellationToken = default)
    {
        ValkeyBackup resource;
        try
        {
            resource = await _client.GetAsync<ValkeyBackup>(request.NamespacedName, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (KubeErrorHelper.IsNotFound(ex))
        {
            _logger.LogInformation("ValkeyBackup {Key} not found; ignoring since object must be deleted.", request.NamespacedName);
            return ReconcileResult.Empty;
        }

        _logger.LogInformation("Reconciling ValkeyBackup {Key}", NamespacedName.FromObject(resource));

        // TODO(user): your logic here
        _ = _scheme;

        return ReconcileResult.Empty;
    }

    public void SetupWithManager(IManager mgr)
    {
        ArgumentNullException.ThrowIfNull(mgr);

        Ctrl.NewControllerManagedBy(mgr)
            .For<ValkeyBackup>()
            .Named("valkeybackup")
            .Complete(this);
    }
}