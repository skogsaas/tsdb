namespace Shared.Extensions;

public static class WindowExtensions
{
    public static bool Contains(this TimeWindow window, DateTimeOffset timestamp) 
        => window.StartTime <= timestamp && timestamp < window.EndTime;
}
