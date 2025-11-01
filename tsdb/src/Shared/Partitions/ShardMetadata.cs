namespace Shared.Partitions;

public record ShardMetadata
{
    public int Id { get; init; }
    public string Path { get; set; }
    public int Count { get; set; }
}
