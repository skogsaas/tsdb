using Insite.Tsdb.Ingester.Models;
using Shared;

namespace Insite.Tsdb.Ingester.Services;

public class ShardResolver : IResolver<MeasurementData>
{
    public int ResolveShard(MeasurementData entity)
    {
        return entity.TimeSeriesId;
    }

    public DateTimeOffset ResolveTimestamp(MeasurementData entity)
    {
        return DateTimeOffset.FromUnixTimeMilliseconds(entity.Timestamp);
    }
}
