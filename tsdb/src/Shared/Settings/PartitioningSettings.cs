namespace Shared.Settings;

public record PartitioningSettings
{
    /// <summary>
    /// Number of shards to use when storing entities.
    /// </summary>
    public required int Shards { get; init; }

    /// <summary>
    /// Number of shards each input shard should be split into during compression.
    /// This is used to better sort the shard data during compression.
    /// </summary>
    public required int CompressionSplitRatio { get; init; }

    public required IList<AgeWindow> Windows { get; init; }

    public record AgeWindow
    {
        public required string PartitionSize { get; set; }
        public required string Age { get; set; }
    }
}
