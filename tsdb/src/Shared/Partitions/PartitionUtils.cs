using ProtoBuf.WellKnownTypes;

namespace Shared.Partitions;

public static class PartitionUtils
{
    public static Func<DateTimeOffset, TimeWindow> GetWindowFunc(string partitionSize)
    {
        partitionSize = partitionSize.Trim();
        var size = int.Parse(partitionSize.TakeWhile(c => char.IsNumber(c)).ToArray());
        var unit = new string(partitionSize.SkipWhile(c => char.IsNumber(c)).ToArray());

        if (size == 0)
        {
            return _ => new TimeWindow(DateTimeOffset.MaxValue, DateTimeOffset.MaxValue);
        }

        switch (unit)
        {
            case "m":
            case "min":
            case "minute":
            case "minutes":
                return timestamp =>
                {
                    var startTime = RoundTimestamp(timestamp, size * 60);
                    return new TimeWindow(startTime, startTime + TimeSpan.FromMinutes(size));
                };

            case "h":
            case "hour":
            case "hours":
                return timestamp =>
                {
                    var startTime = RoundTimestamp(timestamp, size * 3600);
                    return new TimeWindow(startTime, startTime + TimeSpan.FromHours(size));
                };

            case "d":
            case "day":
            case "days":
                return timestamp =>
                {
                    var startTime = timestamp.Subtract(TimeSpan.FromDays(timestamp.DayOfYear % size));
                    return new TimeWindow(startTime, startTime + TimeSpan.FromDays(size));
                };

            case "M":
            case "month":
            case "months":
                return timestamp =>
                {
                    var startTime = new DateTimeOffset(timestamp.Year, timestamp.Month / size * size, 1, 0, 0, 0, TimeSpan.Zero);
                    return new TimeWindow(startTime, startTime.AddMonths(size));
                };

            case "y":
            case "year":
            default:
                return timestamp =>
                {
                    var startTime = new DateTimeOffset(timestamp.Year, 1, 1, 0, 0, 0, TimeSpan.Zero);
                    return new TimeWindow(startTime, startTime.AddYears(size));
                };
        }
    }

    public static TimeWindow GetWindow(string partitionSize, DateTimeOffset timestamp)
    {
        return GetWindowFunc(partitionSize)(timestamp);
    }

    public static string GetId(string partitionSize, DateTimeOffset timestamp)
    {
        return GetIdFunc(partitionSize)(timestamp);
    }

    public static Func<DateTimeOffset, string> GetIdFunc(string partitionSize)
    {
        var size = int.Parse(partitionSize.TakeWhile(char.IsNumber).ToArray());
        var unit = new string(partitionSize.SkipWhile(char.IsNumber).ToArray());

        switch (unit)
        {
            case "m":
            case "min":
            case "minute":
            case "minutes":
                return timestamp => 
                {
                    timestamp = RoundTimestamp(timestamp, size * 60);
                    return timestamp.ToString("yyyy-MM-ddTHH-mm");
                };

            case "h":
            case "hour":
            case "hours":
                return timestamp =>
                {
                    timestamp = RoundTimestamp(timestamp, size * 3600);
                    return timestamp.ToString("yyyy-MM-ddTHH");
                };

            case "d":
            case "day":
            case "days":
                return timestamp =>
                {
                    timestamp = timestamp.Subtract(TimeSpan.FromDays(timestamp.DayOfYear % size));
                    return timestamp.ToString("yyyy-MM-dd");
                };

            case "M":
            case "month":
            case "months":
                return timestamp =>
                {
                    timestamp = new DateTimeOffset(timestamp.Year, timestamp.Month / size * size, 1, 0, 0, 0, TimeSpan.Zero);
                    return timestamp.ToString("yyyy-MM");
                };

            case "y":
            case "year":
            default:
                return timestamp =>
                {
                    timestamp = new DateTimeOffset(timestamp.Year, 1, 1, 0, 0, 0, TimeSpan.Zero);
                    return timestamp.ToString("yyyy");
                };
        }
    }

    private static DateTimeOffset RoundTimestamp(DateTimeOffset timestamp, long size)
    {
        var unixTime = timestamp.ToUnixTimeSeconds();

        // First divide the timestamp by the size in order to reduce the timestamp to the nearest size.
        var truncated = unixTime / size;

        // Then multiply the truncated timestamp by the size to expand it back to the original size
        var expanded = truncated * size;

        return DateTimeOffset.FromUnixTimeSeconds(expanded);
    }
}
