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
    private sealed record Attempt(string Request, string? Dispatch, HashSet<Member> Members,
        string[] Unavailable, int Delay, DateTimeOffset RetryAt);
    private readonly Dictionary<string, Attempt> attempts = [];

    private static Member Identity(ObservedMember m) => new(m.Name, m.PodUid, m.Live!.RunId, m.Live.AclDigest);

    // Only defer a repeat against the same still-stale processes. A new member,
    // a restart, different live ACL or desired credentials gets an immediate turn.
    internal int Remaining(ExecutionSnapshot snapshot, string request, IEnumerable<ObservedMember> members,
        DateTimeOffset now, string? requiredDispatch = null, string[]? unavailable = null)
    {
        if (snapshot.Operation is not { Kind: "AclSync", Phase: "Succeeded" or "Failed" } op ||
            op.TargetUid != snapshot.Target.Uid || requiredDispatch != null && op.RequestUid != requiredDispatch)
            return 0;

        lock (attempts)
        {
            if (!attempts.TryGetValue(snapshot.Target.Uid, out var last) ||
                last.Request != request || last.Dispatch != op.RequestUid || last.RetryAt <= now ||
                (op.Phase == "Failed") != (last.Unavailable.Length > 0) ||
                !last.Unavailable.SequenceEqual(unavailable ?? [])) return 0;
            foreach (var m in members)
                if (m.Live == null || !last.Members.Contains(Identity(m))) return 0;
            return (int)Math.Ceiling((last.RetryAt - now).TotalSeconds);
        }
    }

    internal void Loaded(string uid, string request, string? dispatch, IEnumerable<ObservedMember> members,
        DateTimeOffset now, string[]? unavailable = null)
    {
        var loaded = members.Select(Identity).ToHashSet();
        lock (attempts)
        {
            // Either controller may own the next attempt at the same file.
            int delay = attempts.TryGetValue(uid, out var last) && last.Request == request &&
                (dispatch == null || dispatch == request || dispatch == last.Dispatch) &&
                last.RetryAt.AddSeconds(15) >= now && loaded.IsSubsetOf(last.Members)
                ? Math.Min(10, 2 * last.Delay) : 2;
            if (attempts.Count >= 256 && !attempts.ContainsKey(uid))
                attempts.Remove(attempts.MinBy(entry => entry.Value.RetryAt).Key);
            attempts[uid] = new(request, dispatch, loaded, unavailable ?? [], delay, now.AddSeconds(delay));
        }
    }

    internal void Verified(string uid)
    {
        lock (attempts) attempts.Remove(uid);
    }
}
