using System.Globalization;

namespace ValkeyCube.Controllers;

internal sealed class CronSchedule
{
    private readonly bool[] minutes, hours, days, months, weekdays;
    private readonly bool eitherDay;
    private readonly TimeZoneInfo zone;

    internal CronSchedule(string expression, string timezone = "UTC")
    {
        var fields = expression.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries);
        if (fields.Length != 5) throw new FormatException("Expected five cron fields");
        minutes = Parse(fields[0], 0, 59);
        hours = Parse(fields[1], 0, 23);
        days = Parse(fields[2], 1, 31);
        months = Parse(fields[3], 1, 12, "JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC");
        weekdays = Parse(fields[4], 0, 7, "SUN MON TUE WED THU FRI SAT");
        weekdays[0] |= weekdays[7];
        eitherDay = !fields[2].StartsWith('*') && !fields[4].StartsWith('*');
        zone = timezone == "UTC" ? TimeZoneInfo.Utc : TimeZoneInfo.FindSystemTimeZoneById(timezone);
    }

    private static bool[] Parse(string field, int min, int max, string? names = null)
    {
        var aliases = names?.Split(' ');
        int Value(string token)
        {
            if (aliases != null && Array.IndexOf(aliases, token.ToUpperInvariant()) is >= 0 and var index)
                return min + index;
            if (!int.TryParse(token, NumberStyles.None, CultureInfo.InvariantCulture, out var value) ||
                value < min || value > max) throw new FormatException("Invalid cron field");
            return value;
        }

        var allowed = new bool[max + 1];
        foreach (var item in field.Split(','))
        {
            var parts = item.Split('/');
            var range = parts[0].Split('-');
            int step = 1;
            if (range.Length > 2 || parts.Length > 2 || parts.Length == 2 &&
                (range.Length == 1 && parts[0] != "*" ||
                !int.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out step) || step <= 0))
                throw new FormatException("Invalid cron step");
            int start = parts[0] == "*" ? min : Value(range[0]);
            int end = parts[0] == "*" ? max : Value(range[^1]);
            if (end < start) throw new FormatException("Inverted cron range");
            for (long i = start; i <= end; i += step) allowed[i] = true;
        }
        return allowed;
    }

    internal bool Matches(DateTimeOffset utc)
    {
        var local = TimeZoneInfo.ConvertTime(utc, zone);
        return MatchesHour(local) && MatchesMinute(local);
    }

    // During a fold the larger offset is the first occurrence of the local minute.
    private bool MatchesMinute(DateTimeOffset local) => minutes[local.Minute] &&
        (!zone.IsAmbiguousTime(local.DateTime) || local.Offset == zone.GetAmbiguousTimeOffsets(local.DateTime).Max());

    private bool MatchesHour(DateTimeOffset local)
    {
        var dom = days[local.Day];
        var dow = weekdays[(int)local.DayOfWeek];
        return months[local.Month] && (eitherDay ? dom || dow : dom && dow) && hours[local.Hour];
    }

    internal DateTimeOffset Next(DateTimeOffset after) => Find(Minute(after).AddMinutes(1), 1)
        ?? throw new FormatException("Schedule has no occurrence");
    internal DateTimeOffset? Latest(DateTimeOffset through, DateTimeOffset after) => Find(Minute(through), -1, after);

    private static DateTimeOffset Minute(DateTimeOffset t) => new(t.UtcTicks - t.UtcTicks % TimeSpan.TicksPerMinute, TimeSpan.Zero);

    // Walk instants, so a local clock change never creates an invalid or duplicate UTC instant.
    // Eight years covers February 29 across a non-leap century. Skip whole nonmatching hours.
    private DateTimeOffset? Find(DateTimeOffset cursor, int direction, DateTimeOffset? after = null)
    {
        var limit = cursor.AddYears(direction * 8);
        while ((direction > 0 ? cursor <= limit : cursor >= limit) && (after == null || cursor > after))
        {
            var local = TimeZoneInfo.ConvertTime(cursor, zone);
            bool candidate = MatchesHour(local);
            if (candidate && MatchesMinute(local)) return cursor;
            int jump = direction > 0 ? 60 - local.Minute : local.Minute + 1;
            if (jump > 1 && !candidate &&
                zone.GetUtcOffset(cursor.AddMinutes(direction * jump)) == local.Offset)
                cursor = cursor.AddMinutes(direction * jump);
            else cursor = cursor.AddMinutes(direction);
        }
        return null;
    }
}
