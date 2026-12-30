using ValkeyCube.Api.V1alpha1;

namespace ValkeyCube.Planning;

public abstract record ShardRecommendation
{
    private ShardRecommendation() { }
    public sealed record Hold(string Reason) : ShardRecommendation;
    public sealed record Scale(int TargetShards) : ShardRecommendation;
}

public static class ShardAutoscalingPlanner
{
    public static bool ZoneSafe(int primaries, int zones) => zones > 0 &&
        primaries - (primaries + zones - 1) / zones >= primaries / 2 + 1;

    // Recommend a spec target only. The physical plan checks observed placement before migration.
    public static ShardRecommendation Evaluate(ValkeyShardAutoscalingSpec spec, int currentShards,
        ValkeyPlacementSpec placement, DateTimeOffset nowUtc, PlanningPolicyContext policy, int? observedZoneCount = null)
    {
        if (!spec.Enabled) return new ShardRecommendation.Hold("Disabled");
        if (policy.LastScaleAt is { } last && nowUtc - last < TimeSpan.FromSeconds(spec.CooldownSeconds))
            return new ShardRecommendation.Hold("Scale cooldown");
        var samples = policy.UtilizationHistory.Where(s => s.At <= nowUtc).OrderByDescending(s => s.At).ToArray();
        bool Sustained(int seconds, Func<UtilizationSample, bool> matches)
        {
            var since = nowUtc.AddSeconds(-seconds);
            if (samples.Length == 0 || samples[0].At < since) return false;
            var anchor = samples.FirstOrDefault(s => s.At <= since);
            return anchor != null && samples.TakeWhile(s => s.At >= anchor.At).All(matches);
        }

        bool increase = currentShards < spec.MinShards || currentShards < spec.MaxShards &&
            Sustained(spec.ScaleOutStabilizationSeconds, s =>
                s.MemoryPercent >= spec.MemoryScaleOutPercent || s.CpuPercent is { } cpu && cpu >= spec.CpuScaleOutPercent);
        if (!increase && (!spec.AllowAutomaticScaleIn || currentShards <= spec.MinShards ||
            currentShards <= spec.MaxShards && !Sustained(spec.ScaleInStabilizationSeconds, s =>
                s.MemoryPercent <= spec.MemoryScaleInPercent && (s.CpuPercent is not { } cpu || cpu < spec.CpuScaleOutPercent))))
            return new ShardRecommendation.Hold("No sustained demand for an allowed change");

        int? zones = placement.PreferredZones is { Count: > 0 } preferred ? preferred.Distinct().Count() : observedZoneCount;
        int direction = increase ? 1 : -1;
        int start = Math.Clamp(currentShards + direction, spec.MinShards, spec.MaxShards);
        for (int n = start; n >= spec.MinShards && n <= spec.MaxShards && n != currentShards; n += direction)
        {
            if (placement.StrictZoneQuorum && zones.HasValue && !ZoneSafe(n, zones.Value)) continue;
            if (!increase && samples.Length > 0 && samples[0].MemoryPercent * currentShards > spec.TargetMemoryUtilizationPercent * n)
                break;
            return new ShardRecommendation.Scale(n);
        }
        return new ShardRecommendation.Hold("No safe shard count within bounds");
    }
}
