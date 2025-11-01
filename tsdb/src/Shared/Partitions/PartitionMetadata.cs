namespace Shared.Partitions;

public record PartitionMetadata : TimeWindow
{
    public string Id { get; init; }
    public IList<ShardMetadata> Shards { get; init; } = new List<ShardMetadata>();
}
