using System.Runtime.CompilerServices;
using ControllerRuntime.Client;
using ValkeyCube.Execution;
using ValkeyCube.Observation;

namespace ValkeyCube.Controllers;

// Both controllers can load the same projected file. A successful LOAD only
// acknowledges the mounted version, which can lag the Secret by many seconds.
// Share retry pacing per manager, never evidence of convergence.
internal sealed class AclReloadRetry
{
    private static readonly ConditionalWeakTable<IKubeClient, AclReloadRetry> Managers = new();
    internal static AclReloadRetry For(IKubeClient client) => Managers.GetValue(client, _ => new());

    private readonly record struct Member(string Name, string? PodUid, string RunId, string Digest);
    // Keep early retries responsive. Long projection delays otherwise keep
    // every member reloading the same file every ten seconds.
    private static readonly int[] DelaySeconds = [2, 4, 8, 10, 20];
    private const int MaxDispatchesPerTarget = 256;
    private sealed record Attempt(string Request, string? LatestDispatch, HashSet<string> Dispatches,
        HashSet<Member> Members, string[] Unavailable, int Index, DateTimeOffset LoadedAt)
    {
        internal int Delay => DelaySeconds[Index];
    }
    private readonly Dictionary<string, Attempt> attempts = [];

    private static Member Identity(ObservedMember m) => new(m.Name, m.PodUid, m.Live!.RunId, m.Live.AclDigest);

    internal readonly record struct Window(int Remaining, bool DisabledDispatched, bool DeletionDispatched);

    // Only defer a repeat against the same still-stale processes. A new member,
    // a restart, different live ACL or desired credentials gets an immediate turn.
    internal Window RetryWindow(ExecutionSnapshot snapshot, string request, IEnumerable<ObservedMember> members,
        DateTimeOffset now, string? deletion = null, string[]? unavailable = null)
    {
        if (snapshot.Operation is not { Kind: "AclSync", Phase: "Succeeded" or "Failed" } op ||
            op.TargetUid != snapshot.Target.Uid)
            return default;

        lock (attempts)
        {
            if (!attempts.TryGetValue(snapshot.Target.Uid, out var last) ||
                last.Request != request || last.LatestDispatch != op.RequestUid ||
                (op.Phase == "Failed") != (last.Unavailable.Length > 0) ||
                !last.Unavailable.SequenceEqual(unavailable ?? [])) return default;
            // A wall-clock correction must not turn a short retry into an
            // unbounded wait or carry the old backoff into the next attempt.
            double elapsed = (now - last.LoadedAt).TotalSeconds;
            if (elapsed < 0 || elapsed >= last.Delay) return default;
            foreach (var m in members)
                if (m.Live == null || !last.Members.Contains(Identity(m))) return default;
            return new((int)Math.Ceiling(last.Delay - elapsed), last.Dispatches.Count > 0,
                deletion != null && last.Dispatches.Contains(deletion));
        }
    }

    // A disconnect changes the checkpoint but does not reload the file or
    // extend its deadline. The first user dispatch also covers disabled users.
    internal void Disconnected(ExecutionSnapshot snapshot, string request, string dispatch)
    {
        lock (attempts)
        {
            if (!attempts.TryGetValue(snapshot.Target.Uid, out var last) || last.Request != request ||
                last.LatestDispatch != snapshot.Operation?.RequestUid) return;
            if (last.Dispatches.Count >= MaxDispatchesPerTarget) last.Dispatches.Remove(last.Dispatches.First());
            last.Dispatches.Add(dispatch);
            attempts[snapshot.Target.Uid] = last with { LatestDispatch = dispatch };
        }
    }

    internal void Loaded(string uid, string request, string? dispatch, IEnumerable<ObservedMember> members,
        DateTimeOffset now, string[]? unavailable = null)
    {
        var loaded = members.Select(Identity).ToHashSet();
        lock (attempts)
        {
            // Either controller may own the next attempt at the same file.
            int index = 0;
            if (attempts.TryGetValue(uid, out var last) && last.Request == request &&
                last.Unavailable.SequenceEqual(unavailable ?? []) && loaded.IsSubsetOf(last.Members) &&
                now >= last.LoadedAt && now - last.LoadedAt <= TimeSpan.FromSeconds(last.Delay + 15))
                index = Math.Min(DelaySeconds.Length - 1, last.Index + 1);
            if (attempts.Count >= 256 && !attempts.ContainsKey(uid))
                attempts.Remove(attempts.MinBy(entry => entry.Value.LoadedAt).Key);
            attempts[uid] = new(request, dispatch, dispatch == null ? [] : [dispatch], loaded, unavailable ?? [], index, now);
        }
    }

    internal void Verified(string uid)
    {
        lock (attempts) attempts.Remove(uid);
    }
}
