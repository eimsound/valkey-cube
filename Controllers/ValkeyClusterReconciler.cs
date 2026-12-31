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
*/
using ControllerRuntime.Client;
using ControllerRuntime.Manager;
using ControllerRuntime.Reconcile;
using ControllerRuntime.Recorder;
using KubeMachinery.Annotations;
using KubeMachinery.Schema;
using Microsoft.Extensions.Logging;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Execution;
using ValkeyCube.Metrics;
using ValkeyCube.Observation;

namespace ValkeyCube.Controllers;

[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyclusters"], Verbs = ["get", "list", "watch", "patch"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyclusters/status"], Verbs = ["get", "patch", "update"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyclusters/finalizers"], Verbs = ["update"])]
[KubebuilderRbac(Groups = ["valkey.valkey-cube.io"], Resources = ["valkeyusers"], Verbs = ["get", "list", "watch"])]
[KubebuilderRbac(Groups = [""], Resources = ["pods", "persistentvolumeclaims", "services", "secrets", "configmaps"], Verbs = ["get", "list", "watch", "create", "patch", "delete"])]
[KubebuilderRbac(Groups = [""], Resources = ["pods/eviction"], Verbs = ["create"])]
[KubebuilderRbac(Groups = [""], Resources = ["nodes"], Verbs = ["get", "list", "watch"])]
[KubebuilderRbac(Groups = [""], Resources = ["events"], Verbs = ["create", "patch"])]
[KubebuilderRbac(Groups = ["discovery.k8s.io"], Resources = ["endpointslices"], Verbs = ["list"])]
[KubebuilderRbac(Groups = ["policy"], Resources = ["poddisruptionbudgets"], Verbs = ["get", "list", "watch", "create", "patch", "delete"])]
[KubebuilderRbac(Groups = ["cert-manager.io"], Resources = ["certificates"], Verbs = ["get", "list", "watch", "create", "patch", "delete"])]
[KubebuilderRbac(Groups = ["monitoring.coreos.com"], Resources = ["servicemonitors"], Verbs = ["get", "list", "watch", "create", "patch", "delete"])]
public sealed class ValkeyClusterReconciler : IReconciler
{
    private readonly TopologyReconciler<ValkeyCluster> topology;

    public ValkeyClusterReconciler(IKubeClient client, Scheme scheme,
        ILogger<ValkeyClusterReconciler>? logger = null, IReader? apiReader = null,
        OperationStateMachine? stateMachine = null, TransitionExecutor? executor = null,
        IValkeyNodeProbe? probe = null, IRestMapper? restMapper = null, IEventRecorder? eventRecorder = null,
        ValkeyOperatorMetrics? metrics = null, TimeProvider? timeProvider = null, IValkeyExecutionTransport? transport = null,
        ObservationOptions? observationOptions = null)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(scheme);
        var reader = apiReader ?? client;
        observationOptions ??= new();
        executor ??= new(stateMachine ?? new(client, timeProvider),
            transport ?? new LiveValkeyExecutionTransport(reader, observationOptions.ClusterDomain), apiReader: reader);
        topology = new(client, reader, executor, probe, restMapper, eventRecorder, metrics, timeProvider, logger, observationOptions);
    }

    public Task<ReconcileResult> ReconcileAsync(ReconcileRequest request, CancellationToken cancellationToken = default) =>
        topology.ReconcileAsync(request, cancellationToken);

    public void SetupWithManager(IManager mgr) => topology.SetupWithManager(mgr, this);
}
