using ControllerRuntime.Client;
using ControllerRuntime.Reconcile;
using k8s.Models;
using ValkeyCube.Api.V1alpha1;
using ValkeyCube.Observation;
using ValkeyCube.Protocol;
using ValkeyCube.Workloads;

namespace ValkeyCube.Controllers;

internal sealed partial class TopologyReconciler<T>
{
    private const string ColdKey = "cold-restart-cluster";
    private const string Safety = "Inspect status.members read-only. Never use replace-member-volume, clear nodes.conf or run ADDSLOTS.";

    private async Task<ReconcileResult?> ColdRestartAsync(ValkeyCluster root, V1Secret? secret, CancellationToken ct)
    {
        if (root.Status is not { } status || TopologyHealth.Bootstrap(status) != BootstrapState.Inactive) return null;
        var records = status.Members?.Where(m => m.Tier == "Core").ToArray() ?? [];
        var target = new WorkloadTarget(root);
        var spec = root.Spec!;
        var state = status.ColdRestart;
        bool running = status.Operation is { Kind: "ColdRestart", Phase: not "Succeeded" };
        if (!running && records.Length == 0 && status.ColdBaseline == null) return null;
        var now = Now.UtcDateTime;
        async Task<ReconcileResult> Save()
        {
            // The status PUT includes the resourceVersion read before any decision.
            await client.Status().UpdateAsync(root, cancellationToken: ct);
            return ReconcileResult.RequeueNow();
        }

        void Condition(string type, bool positive, string reason, string message)
        {
            status.Conditions ??= [];
            var old = status.Conditions.FirstOrDefault(c => c.Type == type);
            var value = positive ? "True" : "False";
            if (old != null) status.Conditions.Remove(old);
            status.Conditions.Add(new()
            {
                Type = type,
                Reason = reason,
                Message = message,
                Status = value,
                ObservedGeneration = root.Metadata.Generation,
                LastTransitionTime = old?.Status == value ? old.LastTransitionTime : now
            });
        }

        void SetStatus(string reason, string message, bool progressing)
        {
            status.Phase = progressing ? "Progressing" : "RecoveryRequired";
            status.ReadyShards = 0;
            Condition("Ready", false, reason, message);
            Condition("ReadServiceAvailable", false, reason, message);
            Condition("RecoveryRequired", !progressing, reason, message);
            Condition("Progressing", progressing, reason, message);
        }

        async Task<ReconcileResult> Report(string reason, string detail, bool halt = false, bool changed = false)
        {
            var message = $"{detail} {Safety}";
            if (halt && state != null) state.Failure = detail;
            if (!changed && status.Phase == "RecoveryRequired" && status.Conditions?.Any(c =>
                c.Type == "RecoveryRequired" && c.Reason == reason && c.Message == message) == true) return After(5);
            SetStatus(reason, message, progressing: false);
            var result = await Save();
            recorder?.Event(root, "Warning", reason, message);
            return result;
        }

        if (running && state == null)
            return await Report("ColdRestartBlocked", "Missing batch checkpoint.");
        if (running && state?.Failure is { } failure) return await Report("ColdRestartBlocked", failure);
        Task<ReconcileResult> Block(string detail)
        {
            bool invalidate = !running && state?.Challenge != null;
            if (invalidate) state!.Challenge = null;
            return Report(running ? "ColdRestartBlocked" : "AllCorePodsMissing", detail, running, invalidate);
        }

        var started = state?.PodUids ?? [];
        var pending = new List<ValkeyMemberRecord>();
        foreach (var record in records)
        {
            var pod = await ReadAsync<V1Pod>(target, record.Name, ct);
            if (!running && pod != null)
            {
                if (state?.Challenge == null) return null;
                state.Challenge = null;
                return await Save();
            }
            if (running && started.TryGetValue(record.Name, out var uid))
            {
                if (pod == null || pod.Metadata.Uid != uid || pod.Metadata.DeletionTimestamp != null ||
                    pod.Metadata.Labels?.TryGetValue(WorkloadLabels.Serving, out var serving) != true || serving != "false" ||
                    pod.Metadata.OwnerReferences?.Any(o => o.Controller == true && o.Uid == target.Uid) != true)
                    return await Block($"Batch Pod changed: {record.Name}.");
            }
            else if (pod != null) return await Block($"Unexpected Pod: {record.Name}.");
            else pending.Add(record);
        }
        if (records.Length != spec.Shards * (1 + spec.ReplicasPerShard) ||
            records.Any(m => string.IsNullOrWhiteSpace(m.PvcName) || string.IsNullOrWhiteSpace(m.PvcUid) ||
                string.IsNullOrWhiteSpace(m.NativeId) || m.Incarnation == null || m.MemberId == null || m.ShardId == null))
            return await Block("Incomplete historical core records.");
        foreach (var r in records)
        {
            var pvc = await ReadAsync<V1PersistentVolumeClaim>(target, r.PvcName!, ct);
            if (pvc == null || pvc.Metadata.Uid != r.PvcUid || pvc.Metadata.DeletionTimestamp != null ||
                pvc.Status?.Phase != "Bound" || pvc.Metadata.OwnerReferences?.Any(o => o.Controller == true) == true)
                return await Block($"Missing, unbound or conflicting original volume: {r.Name}.");
        }
        if (ColdRestartInventory.Validate(root, records) is not { } baseline)
            return await Block("Original volumes match. No complete, current frozen baseline.");
        var frozen = status.ColdBaseline!;
        string fingerprint = ColdRestartInventory.Fingerprint(frozen);
        if (spec.Maintenance.Paused || secret == null || Annotation(root, "replace-member-volume") != null ||
            secret.Data?.ContainsKey(InternalCredentialBundle.SecondaryKey) == true ||
            !running && Active(status.Operation) || status.Members!.Count != records.Length ||
            running && (state == null || status.Operation!.RequestUid != state.ConsumedId ||
                state.ConsumedId == null || state.Fingerprint != fingerprint || status.Operation.TargetUid != target.Uid))
            return await Block("Conflicting operation, credentials, maintenance or membership.");
        var all = await reader.ListAsync<V1Pod>(new()
        {
            Namespace = target.Namespace,
            LabelSelectorObject = new() { MatchLabels = WorkloadLabels.Selector(target) }
        }, ct);
        if (all.Count != (running ? started.Count : 0) ||
            all.Any(p => !started.TryGetValue(p.Metadata.Name, out var uid) || uid != p.Metadata.Uid))
            return await Block("Unexpected active members.");
        if (!running)
        {
            var renew = state?.Challenge == null || state.Fingerprint != fingerprint || state.ExpiresAt == null || state.ExpiresAt <= now;
            if (renew)
                status.ColdRestart = state = new()
                {
                    Challenge = Guid.NewGuid().ToString("N"),
                    Fingerprint = fingerprint,
                    ExpiresAt = DateTimeOffset.FromUnixTimeSeconds(Now.AddMinutes(10).ToUnixTimeSeconds()).UtcDateTime,
                    ConsumedId = state?.ConsumedId
                };
            var token = $"{target.Uid}/{fingerprint}/{state!.Challenge}/{state.ExpiresAt:O}";
            if (renew || Annotation(root, ColdKey) != token)
                return await Report("AllCorePodsMissing", $"All {records.Length} original volumes match. Stop writes, fence old processes and writers, back up original volumes, then set {WorkloadLabels.Prefix}{ColdKey}={token} before expiry.", changed: renew);
            state.ConsumedId = state.Challenge;
            state.Challenge = null;
            status.Operation = new()
            {
                Id = state.ConsumedId,
                Kind = "ColdRestart",
                Phase = "Preparing",
                TargetUid = target.Uid,
                RequestGeneration = root.Metadata.Generation,
                RequestUid = state.ConsumedId,
                StartedAt = now
            };
            SetStatus("ColdRestartInProgress", "Restarting core Pods in isolation until cluster convergence is verified.", progressing: true);
            return await Save();
        }
        var batch = state!;
        var credentials = InternalCredentialBundle.FromSecret(secret);
        if (pending.FirstOrDefault() is { } recordToStart)
        {
            var node = frozen.Nodes.Single(n => n.Pod == recordToStart.Name);
            var projector = new WorkloadProjector(client, target);
            if (!await projector.RecreatePodAsync(ColdRestartInventory.Member(node, recordToStart), credentials,
                node.PvcUid, true, reader, ct, isolated: true)) return await Block($"Pod create preflight failed: {node.Pod}.");
            var created = projector.CreatedPodUid;
            if (string.IsNullOrEmpty(created)) return await Block($"Unconfirmed Pod creation: {node.Pod}.");
            (batch.PodUids ??= [])[node.Pod] = created;
            recordToStart.PodUid = created;
            status.Operation!.Phase = "Verifying";
            return await Save();
        }
        // A MEET handshake appears as a temporary node until the peer identifies itself.
        // Do not send another command on the strength of that transitional view.
        if (batch.SentAt is { } sent && now - sent < TimeSpan.FromSeconds(2)) return After(2);
        var topology = await new ClusterObserver(reader, probe, observationOptions).ObserveAsync(root, ct);
        var pods = ColdRestartInventory.Pods(topology);
        if (topology.Shards.SelectMany(s => s.Members).Any(m => m.PodPresence != ObjectPresence.Present ||
            m.PvcPresence != ObjectPresence.Present || m.PodTerminating || !m.PvcBound ||
            !started.TryGetValue(m.Name, out var uid) || m.PodUid != uid))
            return await Block("Member identity changed during verification.");
        if (topology.Orphans.Count != 0 || topology.ConflictingSlots.Count != 0)
            return await Block("Conflicting members or slots.");
        // Valkey can load all slots and IDs before computing cluster_size on its
        // first state update. Wait for a full report without authorizing MEET.
        if (pods.Count != records.Length || batch.RunIds == null && pods.Any(p =>
                p.Readings.Cluster?.Info is { State: "fail", Size: 0, SlotsAssigned: ValkeyToolContract.ClusterSlotCount }))
            return now - status.Operation!.StartedAt > TimeSpan.FromMinutes(10)
                ? await Block("Incomplete probes. Check network, TLS, ACL and startup guards.") : After(2);
        if (pods.Any(p => p.Readings.Server.Version.ToString() != frozen.Version))
            return await Block("Unexpected Valkey version.");
        var verification = ColdRestartEvidence.Verify(baseline, pods);
        if (verification is not Observation<ColdRestartEvidence>.Known verified)
            return await Block((verification as Observation<ColdRestartEvidence>.Unknown)?.Reason ?? "Incomplete evidence.");
        var runs = pods.ToDictionary(p => p.Pod, p => p.Readings.Server.RunId);
        if (batch.RunIds == null)
        {
            batch.RunIds = runs;
            return await Save();
        }
        if (runs.Any(p => !batch.RunIds.TryGetValue(p.Key, out var run) || run != p.Value))
            return await Block("A process restarted during reunion.");
        var evidence = verified.Value;
        var current = baseline.Nodes.ToDictionary(n => n.Member.Pod, n =>
            n with { Address = pods.Single(p => p.Pod == n.Member.Pod).Address });
        if (batch.MeetSource != null && batch.MeetTarget != null)
        {
            if (!evidence.Confirms(new(current[batch.MeetSource], current[batch.MeetTarget])))
                return now - batch.SentAt > TimeSpan.FromMinutes(2)
                    ? await Block("MEET was not confirmed by reciprocal bus links.") : After(2);
            batch.MeetSource = batch.MeetTarget = null;
            batch.SentAt = null;
            return await Save();
        }
        if (evidence.Converged)
        {
            status.Operation!.Phase = "Succeeded";
            status.Operation.RequestUid = null;
            batch.PodUids = batch.RunIds = null;
            return await Save();
        }
        if (evidence.NextMeet is not { } meet)
            return now - status.Operation!.StartedAt > TimeSpan.FromMinutes(15)
                ? await Block(evidence.PendingReason ?? "Reunion timed out.") : After(2);
        batch.MeetSource = meet.Source.Member.Pod;
        batch.MeetTarget = meet.Target.Member.Pod;
        batch.SentAt = now;
        await Save();
        var members = topology.Shards.SelectMany(s => s.Members).ToDictionary(m => m.Name);
        await executor.MeetColdPeersAsync(target, members[batch.MeetSource], members[batch.MeetTarget], credentials, ct);
        return After(1);
    }
}
