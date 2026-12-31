using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using ValkeyCube.Execution;
using ValkeyCube.Workloads;

namespace ValkeyCube.Metrics;

public sealed class ValkeyOperatorMetrics : IDisposable
{
    public const string MeterName = "ValkeyCube";
    private readonly Meter meter = new(MeterName, "0.1.0-preview.6");
    private readonly Counter<long> operations;
    private readonly ConcurrentDictionary<Key, TargetMetrics> targets = new();

    private readonly record struct Key(string Namespace, string Name, string Kind);

    private sealed class TargetMetrics(Key key, string uid)
    {
        internal readonly string Uid = uid;
        internal readonly KeyValuePair<string, object?>[] Tags =
            [new("namespace", key.Namespace), new("name", key.Name), new("kind", key.Kind)];
        // Policy observation can record a failover before status publishes the first snapshot.
        internal volatile Snapshot? Snapshot;
        internal long Failovers;
    }

    internal sealed record Snapshot(bool Healthy, string Phase, int? DesiredShards, int? ReadyShards,
        int ReadyCore, int? ReadyVoters, int Readers, int ReadyReaders, bool Active, long? MaxLag);

    public ValkeyOperatorMetrics()
    {
        operations = meter.CreateCounter<long>("valkey_cube_operations_total");
        meter.CreateObservableCounter<long>("valkey_cube_unplanned_failovers_total", () => ObserveFailovers(v => v));
        Gauge("target_healthy", s => s.Healthy ? 1 : 0);
        Gauge("desired_shards", s => s.DesiredShards, true);
        Gauge("ready_shards", s => s.ReadyShards, true);
        Gauge("read_replicas", s => s.Readers);
        Gauge("ready_read_replicas", s => s.ReadyReaders);
        Gauge("operation_in_progress", s => s.Active ? 1 : 0);
        Gauge("max_replication_lag_bytes", s => s.MaxLag);
        Gauge("target_phase_info", _ => 1, phase: true);
        Gauge("ready_members", s => s.ReadyCore, tiers: true);
    }

    // Keep Measurement's ref-like Tags outside controller-gen's closed JSON collection types.
    private IEnumerable<Measurement<T>> ObserveFailovers<T>(Func<long, T> convert) where T : struct
    {
        foreach (var (_, target) in targets)
            yield return new(convert(Volatile.Read(ref target.Failovers)), target.Tags);
    }

    private void Gauge(string name, Func<Snapshot, long?> read, bool clusterOnly = false, bool phase = false, bool tiers = false)
    {
        IEnumerable<Measurement<T>> Observe<T>(Func<long, T> convert) where T : struct
        {
            foreach (var (key, target) in targets)
            {
                if (target.Snapshot is not { } snapshot || read(snapshot) is not long value) continue;
                if (tiers)
                {
                    yield return new(convert(value), [.. target.Tags, new("tier", "core")]);
                    yield return new(convert(snapshot.ReadyReaders), [.. target.Tags, new("tier", "reader")]);
                    if (snapshot.ReadyVoters is int voters)
                        yield return new(convert(voters), [.. target.Tags, new("tier", "sentinel")]);
                }
                else if (phase)
                    yield return new(convert(value), [.. target.Tags, new("phase", snapshot.Phase)]);
                else yield return new(convert(value), clusterOnly ? [new("namespace", key.Namespace), new("name", key.Name)] : target.Tags);
            }
        }
        meter.CreateObservableGauge<long>("valkey_cube_" + name, () => Observe(v => v));
    }

    private TargetMetrics Track(WorkloadTarget target) =>
        targets.AddOrUpdate(new(target.Namespace, target.Names.Name, target.Names.Kind),
            static (key, uid) => new(key, uid),
            static (key, current, uid) => current.Uid == uid ? current : new(key, uid), target.Uid);

    internal void Update(WorkloadTarget target, Snapshot snapshot) => Track(target).Snapshot = snapshot;

    internal void Remove(string ns, string name, string kind) => targets.TryRemove(new(ns, name, kind), out _);

    public void RecordOperationExecution(string kind, string operationKind, ExecutionStatus status) =>
        operations.Add(1, new("kind", kind), new("operation_kind", operationKind), new("status", status.ToString()));

    internal void RecordUnplannedFailover(WorkloadTarget target) =>
        Interlocked.Increment(ref Track(target).Failovers);

    public void Dispose() => meter.Dispose();
}
