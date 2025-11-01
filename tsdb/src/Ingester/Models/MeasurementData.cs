using ProtoBuf;

namespace Insite.Tsdb.Ingester.Models;

[ProtoContract]
public record MeasurementData
{
    [ProtoMember(1)]
    public int TimeSeriesId { get; init; }

    [ProtoMember(2)]
    public long Timestamp { get; init; }

    [ProtoMember(3)]
    public double Value { get; init; }
}