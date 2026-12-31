#!/usr/bin/env bash
set -euo pipefail

# Run on a Linux Native AOT build host. Optionally reuse an already built manager image.
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
image=${1:-}
if [[ -z $image ]]; then
    docker build --iidfile "$tmp/image" .
    image=$(cat "$tmp/image")
fi

# Match the manager's invariant Native AOT runtime. Mount only the executable,
# so TimeZoneInfo must read the database shipped in the final image.
cat > "$tmp/ZoneProbe.cs" <<'CS'
Check("Asia/Shanghai", 8, 8);
Check("America/New_York", -5, -4);

static void Check(string id, int january, int july)
{
    var zone = TimeZoneInfo.FindSystemTimeZoneById(id);
    var winter = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    var jan = zone.GetUtcOffset(winter);
    var jul = zone.GetUtcOffset(winter.AddMonths(6));
    Console.WriteLine($"{zone.Id}: January {jan}, July {jul}");
    if (jan != TimeSpan.FromHours(january) || jul != TimeSpan.FromHours(july))
        throw new InvalidOperationException($"Unexpected offsets for {id}");
}
CS
"${DOTNET:-dotnet}" publish "$tmp/ZoneProbe.cs" -c Release -o "$tmp/out" \
    -p:PublishAot=true -p:InvariantGlobalization=true -p:TreatWarningsAsErrors=true
docker run --rm --network none --read-only \
    --mount "type=bind,src=$tmp/out/ZoneProbe,dst=/ZoneProbe,readonly" \
    --entrypoint /ZoneProbe "$image"
