namespace Shared;

public record TimeWindow
{
    public DateTimeOffset StartTime { get; init; }
    public DateTimeOffset EndTime { get; init; }

    public TimeWindow()
    {
    }

    public TimeWindow(DateTimeOffset startTime, DateTimeOffset endTime)
    {
        StartTime = startTime;
        EndTime = endTime;
    }
}