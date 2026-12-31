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

    // Only defer a repeat against the same still-stale processes. A new member,
    // a restart, different live ACL or desired credentials gets an immediate turn.
    internal int Remaining(ExecutionSnapshot snapshot, string request, IEnumerable<ObservedMember> members,
        DateTimeOffset now, string? requiredDispatch = null, string[]? unavailable = null)
    {
        if (snapshot.Operation is not { Kind: "AclSync", Phase: "Succeeded" or "Failed" } op ||
            op.TargetUid != snapshot.Target.Uid)
            return 0;

        lock (attempts)
        {
            if (!attempts.TryGetValue(snapshot.Target.Uid, out var last) ||
                last.Request != request || last.LatestDispatch != op.RequestUid ||
                requiredDispatch != null && !last.Dispatches.Contains(requiredDispatch) ||
                (op.Phase == "Failed") != (last.Unavailable.Length > 0) ||
                !last.Unavailable.SequenceEqual(unavailable ?? [])) return 0;
            // A wall-clock correction must not turn a short retry into an
            // unbounded wait or carry the old backoff into the next attempt.
            double elapsed = (now - last.LoadedAt).TotalSeconds;
            if (elapsed < 0 || elapsed >= last.Delay) return 0;
            foreach (var m in members)
                if (m.Live == null || !last.Members.Contains(Identity(m))) return 0;
            return (int)Math.Ceiling(last.Delay - elapsed);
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
            var loadedAt = now;
            HashSet<string> dispatches = [];
            if (attempts.TryGetValue(uid, out var last) && last.Request == request &&
                last.Unavailable.SequenceEqual(unavailable ?? []) && loaded.IsSubsetOf(last.Members) &&
                now >= last.LoadedAt && now - last.LoadedAt <= TimeSpan.FromSeconds(last.Delay + 15))
            {
                // Each deletion gets its own CLIENT KILL. Remember those dispatches
                // for this window only, without moving the file's retry deadline.
                if (now - last.LoadedAt < TimeSpan.FromSeconds(last.Delay))
                {
                    loadedAt = last.LoadedAt;
                    index = last.Index;
                    dispatches = last.Dispatches;
                }
                else index = Math.Min(DelaySeconds.Length - 1, last.Index + 1);
            }
            if (dispatch != null)
            {
                if (dispatches.Count >= MaxDispatchesPerTarget) dispatches.Remove(dispatches.First());
                dispatches.Add(dispatch);
            }
            if (attempts.Count >= 256 && !attempts.ContainsKey(uid))
                attempts.Remove(attempts.MinBy(entry => entry.Value.LoadedAt).Key);
            attempts[uid] = new(request, dispatch, dispatches, loaded, unavailable ?? [], index, loadedAt);
        }
    }

    internal void Verified(string uid)
    {
        lock (attempts) attempts.Remove(uid);
    }
}
